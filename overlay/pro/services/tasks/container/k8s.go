package container

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/pkg/random"
	"github.com/semaphoreui/semaphore/util"
	"gopkg.in/yaml.v3"
)

// K8sRuntime 通过 Kubernetes API 在临时 Pod 中执行任务。
type K8sRuntime struct {
	server         string
	token          string
	client         *http.Client
	namespace      string
	image          string
	serviceAccount string
	pullSecrets    []string
	pollInterval   time.Duration
	cleanupGrace   time.Duration

	mu      sync.Mutex
	podName string
}

type kubeConfig struct {
	CurrentContext string `yaml:"current-context"`
	Clusters       []struct {
		Name    string `yaml:"name"`
		Cluster struct {
			Server                   string `yaml:"server"`
			CertificateAuthorityData string `yaml:"certificate-authority-data"`
			CertificateAuthority     string `yaml:"certificate-authority"`
			InsecureSkipTLSVerify    bool   `yaml:"insecure-skip-tls-verify"`
		} `yaml:"cluster"`
	} `yaml:"clusters"`
	Users []struct {
		Name string `yaml:"name"`
		User struct {
			Token                 string `yaml:"token"`
			TokenFile             string `yaml:"tokenFile"`
			ClientCertificateData string `yaml:"client-certificate-data"`
			ClientKeyData         string `yaml:"client-key-data"`
			ClientCertificate     string `yaml:"client-certificate"`
			ClientKey             string `yaml:"client-key"`
		} `yaml:"user"`
	} `yaml:"users"`
	Contexts []struct {
		Name    string `yaml:"name"`
		Context struct {
			Cluster   string `yaml:"cluster"`
			User      string `yaml:"user"`
			Namespace string `yaml:"namespace"`
		} `yaml:"context"`
	} `yaml:"contexts"`
}

func decodeMaybeBase64(s string) []byte {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	if data, err := base64.StdEncoding.DecodeString(s); err == nil {
		return data
	}
	return []byte(s)
}

// NewK8sRuntime 根据 runner 配置构造 Kubernetes 运行时客户端。
// KubeconfigPath 为空时使用 in-cluster 配置 (ServiceAccount)。
func NewK8sRuntime(cfg util.RunnerK8sConfig) (*K8sRuntime, error) {
	rt := &K8sRuntime{
		namespace:      cfg.Namespace,
		image:          cfg.Image,
		serviceAccount: cfg.ServiceAccount,
		pollInterval:   time.Duration(cfg.PollIntervalSeconds) * time.Second,
		cleanupGrace:   time.Duration(cfg.CleanupGraceSeconds) * time.Second,
	}
	if rt.namespace == "" {
		rt.namespace = "semaphore"
	}
	if rt.image == "" {
		rt.image = "semaphoreui/job:latest"
	}
	if rt.serviceAccount == "" {
		rt.serviceAccount = "default"
	}
	if rt.pollInterval <= 0 {
		rt.pollInterval = 3 * time.Second
	}
	if rt.cleanupGrace <= 0 {
		rt.cleanupGrace = 30 * time.Second
	}
	for _, s := range strings.Split(cfg.PullSecrets, ",") {
		if s = strings.TrimSpace(s); s != "" {
			rt.pullSecrets = append(rt.pullSecrets, s)
		}
	}

	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}

	if path := strings.TrimSpace(cfg.KubeconfigPath); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read kubeconfig: %w", err)
		}
		var kc kubeConfig
		if err = yaml.Unmarshal(data, &kc); err != nil {
			return nil, fmt.Errorf("parse kubeconfig: %w", err)
		}
		clusterName, userName, ctxNamespace := "", "", ""
		for _, c := range kc.Contexts {
			if c.Name == kc.CurrentContext {
				clusterName, userName, ctxNamespace = c.Context.Cluster, c.Context.User, c.Context.Namespace
				break
			}
		}
		for _, cl := range kc.Clusters {
			if cl.Name != clusterName {
				continue
			}
			rt.server = strings.TrimRight(cl.Cluster.Server, "/")
			if cl.Cluster.InsecureSkipTLSVerify {
				tlsConfig.InsecureSkipVerify = true //nolint:gosec // kubeconfig 显式配置
			}
			ca := decodeMaybeBase64(cl.Cluster.CertificateAuthorityData)
			if len(ca) == 0 && cl.Cluster.CertificateAuthority != "" {
				ca, _ = os.ReadFile(cl.Cluster.CertificateAuthority)
			}
			if len(ca) > 0 {
				pool := x509.NewCertPool()
				pool.AppendCertsFromPEM(ca)
				tlsConfig.RootCAs = pool
			}
		}
		for _, u := range kc.Users {
			if u.Name != userName {
				continue
			}
			rt.token = u.User.Token
			if rt.token == "" && u.User.TokenFile != "" {
				if t, err := os.ReadFile(u.User.TokenFile); err == nil {
					rt.token = strings.TrimSpace(string(t))
				}
			}
			certData := decodeMaybeBase64(u.User.ClientCertificateData)
			keyData := decodeMaybeBase64(u.User.ClientKeyData)
			if len(certData) == 0 && u.User.ClientCertificate != "" {
				certData, _ = os.ReadFile(u.User.ClientCertificate)
			}
			if len(keyData) == 0 && u.User.ClientKey != "" {
				keyData, _ = os.ReadFile(u.User.ClientKey)
			}
			if len(certData) > 0 && len(keyData) > 0 {
				if cert, err := tls.X509KeyPair(certData, keyData); err == nil {
					tlsConfig.Certificates = []tls.Certificate{cert}
				}
			}
		}
		if ctxNamespace != "" && strings.TrimSpace(cfg.Namespace) == "" {
			rt.namespace = ctxNamespace
		}
	} else {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("kubernetes configuration is required: set kubeconfig or run inside a cluster")
		}
		rt.server = "https://" + host + ":" + port
		const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"
		if token, err := os.ReadFile(saDir + "/token"); err == nil {
			rt.token = strings.TrimSpace(string(token))
		}
		if ca, err := os.ReadFile(saDir + "/ca.crt"); err == nil {
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(ca)
			tlsConfig.RootCAs = pool
		}
	}
	if rt.server == "" {
		return nil, errors.New("kubernetes server is not configured")
	}
	rt.client = &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}}
	return rt, nil
}

func (k *K8sRuntime) do(ctx context.Context, method, apiPath string, body any) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, k.server+apiPath, reader)
	if err != nil {
		return nil, err
	}
	if k.token != "" {
		req.Header.Set("Authorization", "Bearer "+k.token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	return k.client.Do(req)
}

// Run 创建 Pod 运行任务, 把 Pod 日志按行回调, 返回容器退出码, 结束后删除 Pod。
func (k *K8sRuntime) Run(ctx context.Context, spec Spec, onLine func(line string)) (int, error) {
	image := spec.Image
	if image == "" {
		image = k.image
	}
	podName := "semaphore-job-" + strings.ToLower(random.String(10))
	labels := map[string]string{"app.kubernetes.io/managed-by": "semaphore-runner"}
	for key, value := range spec.Labels {
		labels[key] = value
	}

	env := make([]map[string]string, 0, len(spec.Env))
	for name, value := range spec.Env {
		env = append(env, map[string]string{"name": name, "value": value})
	}
	var volumes []map[string]any
	var mounts []map[string]any
	for i, b := range spec.Binds {
		volName := fmt.Sprintf("bind-%d", i)
		volumes = append(volumes, map[string]any{
			"name":     volName,
			"hostPath": map[string]any{"path": b.HostPath, "type": "DirectoryOrCreate"},
		})
		mounts = append(mounts, map[string]any{
			"name":      volName,
			"mountPath": b.ContainerPath,
			"readOnly":  b.ReadOnly,
		})
	}

	container := map[string]any{
		"name":         "job",
		"image":        image,
		"command":      spec.Command,
		"env":          env,
		"workingDir":   spec.WorkDir,
		"volumeMounts": mounts,
	}
	podSpec := map[string]any{
		"restartPolicy":      "Never",
		"serviceAccountName": k.serviceAccount,
		"containers":         []map[string]any{container},
		"volumes":            volumes,
	}
	if len(k.pullSecrets) > 0 {
		secrets := make([]map[string]string, 0, len(k.pullSecrets))
		for _, s := range k.pullSecrets {
			secrets = append(secrets, map[string]string{"name": s})
		}
		podSpec["imagePullSecrets"] = secrets
	}
	pod := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   map[string]any{"name": podName, "labels": labels},
		"spec":       podSpec,
	}

	resp, err := k.do(ctx, http.MethodPost, "/api/v1/namespaces/"+url.PathEscape(k.namespace)+"/pods", pod)
	if err != nil {
		return -1, err
	}
	bodyData, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return -1, fmt.Errorf("k8s create pod status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyData)))
	}

	k.mu.Lock()
	k.podName = podName
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		if k.podName == podName {
			k.podName = ""
		}
		k.mu.Unlock()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), k.cleanupGrace+10*time.Second)
		defer cancel()
		grace := int(k.cleanupGrace.Seconds())
		if delResp, delErr := k.do(cleanupCtx, http.MethodDelete,
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=%d", url.PathEscape(k.namespace), url.PathEscape(podName), grace), nil); delErr == nil {
			_ = delResp.Body.Close()
		}
	}()

	logCtx, cancelLogs := context.WithCancel(context.Background())
	defer cancelLogs()
	go func() {
		logResp, logErr := k.do(logCtx, http.MethodGet,
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/log?follow=true&container=job", url.PathEscape(k.namespace), url.PathEscape(podName)), nil)
		if logErr != nil {
			return
		}
		defer logResp.Body.Close() //nolint:errcheck
		scanner := bufio.NewScanner(logResp.Body)
		scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			if onLine != nil {
				onLine(strings.TrimRight(scanner.Text(), "\r"))
			}
		}
	}()

	exitCode := -1
	for {
		select {
		case <-ctx.Done():
			killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = k.Kill(killCtx)
			cancel()
			return -1, ctx.Err()
		case <-time.After(k.pollInterval):
		}
		code, finished, err := k.podStatus(ctx, podName)
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			return -1, err
		}
		if finished {
			exitCode = code
			break
		}
	}
	time.Sleep(200 * time.Millisecond)
	cancelLogs()
	return exitCode, nil
}

func (k *K8sRuntime) podStatus(ctx context.Context, podName string) (exitCode int, finished bool, err error) {
	resp, err := k.do(ctx, http.MethodGet, fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(k.namespace), url.PathEscape(podName)), nil)
	if err != nil {
		return -1, false, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode >= 300 {
		return -1, false, fmt.Errorf("k8s get pod status %d", resp.StatusCode)
	}
	var pod struct {
		Status struct {
			Phase             string `json:"phase"`
			ContainerStatuses []struct {
				State struct {
					Terminated *struct {
						ExitCode int `json:"exitCode"`
					} `json:"terminated"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&pod); err != nil {
		return -1, false, err
	}
	switch pod.Status.Phase {
	case "Succeeded":
		return 0, true, nil
	case "Failed":
		code := 1
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Terminated != nil {
				code = cs.State.Terminated.ExitCode
				break
			}
		}
		return code, true, nil
	default:
		return -1, false, nil
	}
}

// Kill 立即删除正在运行的 Pod。
func (k *K8sRuntime) Kill(ctx context.Context) error {
	k.mu.Lock()
	podName := k.podName
	k.mu.Unlock()
	if podName == "" {
		return nil
	}
	resp, err := k.do(ctx, http.MethodDelete,
		fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", url.PathEscape(k.namespace), url.PathEscape(podName)), nil)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("k8s delete pod status %d", resp.StatusCode)
	}
	return nil
}

func (k *K8sRuntime) Close() error {
	if tr, ok := k.client.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	return nil
}
