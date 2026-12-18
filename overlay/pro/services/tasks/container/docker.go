package container

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/pkg/random"
	"github.com/semaphoreui/semaphore/util"
)

// DockerRuntime 通过 Docker Engine API 在临时容器中执行任务。
type DockerRuntime struct {
	client         *http.Client
	baseURL        string // http://docker (unix socket) 或 tcp 地址
	image          string
	network        string
	pullPolicy     string
	privileged     bool
	memory         int64
	cpus           float64
	pollInterval   time.Duration
	cleanupGrace   time.Duration

	mu          sync.Mutex
	containerID string
}

func dockerHostFromConfig(cfg util.RunnerDockerConfig) string {
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = strings.TrimSpace(os.Getenv("DOCKER_HOST"))
	}
	if host == "" {
		host = "unix:///var/run/docker.sock"
	}
	return host
}

// NewDockerRuntime 根据 runner 配置构造 Docker 运行时客户端。
func NewDockerRuntime(cfg util.RunnerDockerConfig) (*DockerRuntime, error) {
	host := dockerHostFromConfig(cfg)
	rt := &DockerRuntime{
		image:        cfg.Image,
		network:      cfg.Network,
		pullPolicy:   cfg.PullPolicy,
		privileged:   cfg.Privileged,
		memory:       parseMemoryBytes(cfg.MemoryLimit),
		cpus:         cfg.CPULimit,
		pollInterval: time.Duration(cfg.PollIntervalSeconds) * time.Second,
		cleanupGrace: time.Duration(cfg.CleanupGraceSeconds) * time.Second,
	}
	if rt.pollInterval <= 0 {
		rt.pollInterval = 2 * time.Second
	}
	if rt.cleanupGrace <= 0 {
		rt.cleanupGrace = 30 * time.Second
	}
	if rt.image == "" {
		rt.image = "semaphoreui/job:latest"
	}
	if rt.network == "" {
		rt.network = "bridge"
	}
	transport := &http.Transport{}
	switch {
	case strings.HasPrefix(host, "unix://"):
		socket := strings.TrimPrefix(host, "unix://")
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		}
		rt.baseURL = "http://docker"
	case strings.HasPrefix(host, "tcp://"), strings.HasPrefix(host, "http://"), strings.HasPrefix(host, "https://"):
		addr := strings.TrimPrefix(strings.TrimPrefix(host, "tcp://"), "http://")
		scheme := "http"
		if strings.HasPrefix(host, "tcp://") && cfg.TLSVerify {
			scheme = "https"
		}
		if strings.HasPrefix(host, "https://") {
			scheme = "https"
		}
		if scheme == "https" {
			tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
			certPath := strings.TrimSpace(cfg.CertPath)
			if certPath != "" {
				ca, err := os.ReadFile(filepath.Join(certPath, "ca.pem"))
				if err == nil {
					pool := x509.NewCertPool()
					pool.AppendCertsFromPEM(ca)
					tlsConfig.RootCAs = pool
				}
				cert, err := tls.LoadX509KeyPair(filepath.Join(certPath, "cert.pem"), filepath.Join(certPath, "key.pem"))
				if err == nil {
					tlsConfig.Certificates = []tls.Certificate{cert}
				}
			}
			transport.TLSClientConfig = tlsConfig
		}
		rt.baseURL = scheme + "://" + addr
	default:
		return nil, fmt.Errorf("unsupported docker host %q", host)
	}
	rt.client = &http.Client{Transport: transport, Timeout: 0}
	return rt, nil
}

func (d *DockerRuntime) do(ctx context.Context, method, apiPath string, body any) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.baseURL+apiPath, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return d.client.Do(req)
}

func drainJSON(resp *http.Response) error {
	defer resp.Body.Close() //nolint:errcheck
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("docker api status %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return nil
}

func (d *DockerRuntime) ensureImage(ctx context.Context, image string) error {
	if d.pullPolicy == "never" {
		return nil
	}
	if d.pullPolicy == "if-not-present" || d.pullPolicy == "" {
		// 本地已有镜像则直接使用
		resp, err := d.do(ctx, http.MethodGet, "/images/"+url.PathEscape(image)+"/json", nil)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
	}
	q := url.Values{}
	q.Set("fromImage", image)
	pullResp, err := d.do(ctx, http.MethodPost, "/images/create?"+q.Encode(), nil)
	if err != nil {
		return fmt.Errorf("pull image %s: %w", image, err)
	}
	return drainJSON(pullResp)
}

// Run 创建并运行容器, 把容器日志按行回调, 返回退出码。
func (d *DockerRuntime) Run(ctx context.Context, spec Spec, onLine func(line string)) (int, error) {
	image := spec.Image
	if image == "" {
		image = d.image
	}
	if err := d.ensureImage(ctx, image); err != nil {
		return -1, err
	}

	env := make([]string, 0, len(spec.Env))
	for k, v := range spec.Env {
		env = append(env, k+"="+v)
	}
	binds := make([]string, 0, len(spec.Binds))
	for _, b := range spec.Binds {
		bind := b.HostPath + ":" + b.ContainerPath
		if b.ReadOnly {
			bind += ":ro"
		}
		binds = append(binds, bind)
	}
	hostConfig := map[string]any{
		"Binds":      binds,
		"NetworkMode": d.network,
	}
	if d.privileged {
		hostConfig["Privileged"] = true
	}
	if d.memory > 0 {
		hostConfig["Memory"] = d.memory
	}
	if d.cpus > 0 {
		hostConfig["NanoCpus"] = int64(d.cpus * 1e9)
	}

	createBody := map[string]any{
		"Image":        image,
		"Cmd":          spec.Command,
		"Env":          env,
		"WorkingDir":   spec.WorkDir,
		"Labels":       spec.Labels,
		"HostConfig":   hostConfig,
		"AttachStdout": true,
		"AttachStderr": true,
		"Tty":          false,
	}
	name := "semaphore-task-" + random.String(12)
	resp, err := d.do(ctx, http.MethodPost, "/containers/create?name="+name, createBody)
	if err != nil {
		return -1, err
	}
	var created struct {
		ID string `json:"Id"`
	}
	bodyData, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return -1, fmt.Errorf("docker create container status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyData)))
	}
	if err = json.Unmarshal(bodyData, &created); err != nil || created.ID == "" {
		return -1, errors.New("docker create container returned no id")
	}
	containerID := created.ID

	d.mu.Lock()
	d.containerID = containerID
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		if d.containerID == containerID {
			d.containerID = ""
		}
		d.mu.Unlock()
		// 清理容器 (后台独立 ctx, 不受已取消的任务 ctx 影响)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), d.cleanupGrace)
		defer cancel()
		if rmResp, rmErr := d.do(cleanupCtx, http.MethodDelete, "/containers/"+containerID+"?force=true&v=true", nil); rmErr == nil {
			_ = rmResp.Body.Close()
		}
	}()

	startResp, err := d.do(ctx, http.MethodPost, "/containers/"+containerID+"/start", nil)
	if err != nil {
		return -1, err
	}
	_ = startResp.Body.Close()
	if startResp.StatusCode >= 300 {
		return -1, fmt.Errorf("docker start container status %d", startResp.StatusCode)
	}

	// 日志流: 独立 context, 在容器结束后由 wait 循环关闭
	logCtx, cancelLogs := context.WithCancel(context.Background())
	defer cancelLogs()
	go func() {
		logResp, logErr := d.do(logCtx, http.MethodGet, "/containers/"+containerID+"/logs?follow=1&stdout=1&stderr=1", nil)
		if logErr != nil {
			return
		}
		defer logResp.Body.Close() //nolint:errcheck
		streamDockerLogs(logResp.Body, onLine)
	}()

	// 等待容器结束或任务被取消
	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()
	exitCode := -1
	for {
		select {
		case <-ctx.Done():
			killCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = d.Kill(killCtx)
			cancel()
			// 等待一小段时间让容器退出, 然后清理
			waitCtx, cancelWait := context.WithTimeout(context.Background(), 10*time.Second)
			code, _ := d.waitContainer(waitCtx, containerID)
			cancelWait()
			return code, ctx.Err()
		case <-ticker.C:
			code, running, err := d.inspectContainer(ctx, containerID)
			if err != nil {
				if ctx.Err() != nil {
					continue
				}
				return -1, err
			}
			if !running {
				exitCode = code
				goto done
			}
		}
	}
done:
	// 给日志流一点时间把尾部输出读完
	time.Sleep(200 * time.Millisecond)
	cancelLogs()
	return exitCode, nil
}

func (d *DockerRuntime) inspectContainer(ctx context.Context, id string) (exitCode int, running bool, err error) {
	resp, err := d.do(ctx, http.MethodGet, "/containers/"+id+"/json", nil)
	if err != nil {
		return -1, false, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode >= 300 {
		return -1, false, fmt.Errorf("docker inspect status %d", resp.StatusCode)
	}
	var info struct {
		State struct {
			Running  bool `json:"Running"`
			ExitCode int  `json:"ExitCode"`
		} `json:"State"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return -1, false, err
	}
	return info.State.ExitCode, info.State.Running, nil
}

func (d *DockerRuntime) waitContainer(ctx context.Context, id string) (int, error) {
	for {
		code, running, err := d.inspectContainer(ctx, id)
		if err != nil {
			return -1, err
		}
		if !running {
			return code, nil
		}
		select {
		case <-ctx.Done():
			return -1, ctx.Err()
		case <-time.After(d.pollInterval):
		}
	}
}

// Kill 终止当前正在运行的容器。
func (d *DockerRuntime) Kill(ctx context.Context) error {
	d.mu.Lock()
	id := d.containerID
	d.mu.Unlock()
	if id == "" {
		return nil
	}
	resp, err := d.do(ctx, http.MethodPost, "/containers/"+id+"/kill", nil)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusConflict {
		return nil
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("docker kill status %d", resp.StatusCode)
	}
	return nil
}

func (d *DockerRuntime) Close() error {
	if tr, ok := d.client.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	return nil
}

// streamDockerLogs 解析 Docker 多路复用日志流 (8 字节头 + 负载) 并按行回调。
func streamDockerLogs(r io.Reader, onLine func(string)) {
	br := bufio.NewReaderSize(r, 32*1024)
	var pending []byte
	flushLines := func(final bool) {
		for {
			idx := bytes.IndexByte(pending, '\n')
			if idx < 0 {
				break
			}
			line := strings.TrimRight(string(pending[:idx]), "\r")
			if onLine != nil {
				onLine(line)
			}
			pending = pending[idx+1:]
		}
		if final && len(pending) > 0 {
			if onLine != nil {
				onLine(strings.TrimRight(string(pending), "\r"))
			}
			pending = nil
		}
	}
	for {
		header := make([]byte, 8)
		if _, err := io.ReadFull(br, header); err != nil {
			// 有些场景 (如 TTY 或简化实现) 没有 8 字节头: 把已读内容当原始文本
			if len(header) > 0 && !allZero(header) {
				pending = append(pending, header...)
			}
			if rest, err2 := io.ReadAll(br); err2 == nil && len(rest) > 0 {
				pending = append(pending, rest...)
			}
			flushLines(true)
			return
		}
		size := int(binary.BigEndian.Uint32(header[4:8]))
		if size <= 0 || size > 16<<20 {
			// 不是标准帧, 当作原始文本处理剩余内容
			rest, _ := io.ReadAll(br)
			pending = append(pending, header...)
			pending = append(pending, rest...)
			flushLines(true)
			return
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(br, payload); err != nil {
			pending = append(pending, payload...)
			flushLines(true)
			return
		}
		pending = append(pending, payload...)
		flushLines(false)
	}
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// parseMemoryBytes 解析 Docker 内存限制字符串, 如 "2g"、"512m"、"1024k"。
func parseMemoryBytes(value string) int64 {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return 0
	}
	multiplier := int64(1)
	switch {
	case strings.HasSuffix(value, "g"), strings.HasSuffix(value, "gb"):
		multiplier = 1 << 30
		value = strings.TrimSuffix(strings.TrimSuffix(value, "gb"), "g")
	case strings.HasSuffix(value, "m"), strings.HasSuffix(value, "mb"):
		multiplier = 1 << 20
		value = strings.TrimSuffix(strings.TrimSuffix(value, "mb"), "m")
	case strings.HasSuffix(value, "k"), strings.HasSuffix(value, "kb"):
		multiplier = 1 << 10
		value = strings.TrimSuffix(strings.TrimSuffix(value, "kb"), "k")
	}
	var n int64
	if _, err := fmt.Sscanf(strings.TrimSpace(value), "%d", &n); err != nil || n <= 0 {
		return 0
	}
	return n * multiplier
}
