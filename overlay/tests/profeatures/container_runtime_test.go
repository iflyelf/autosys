package profeatures

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/pro/services/tasks/container"
	"github.com/semaphoreui/semaphore/util"
)

func dockerLogFrame(stream byte, text string) []byte {
	header := make([]byte, 8)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(text)))
	return append(header, []byte(text)...)
}

func TestDockerRuntime_Run(t *testing.T) {
	var mu sync.Mutex
	var created map[string]any
	removed := false

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/images/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && r.URL.Path == "/containers/create":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			created = body
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"cid123"}`))
		case r.URL.Path == "/containers/cid123/start":
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/containers/cid123/logs":
			var buf bytes.Buffer
			buf.Write(dockerLogFrame(1, "hello\n"))
			buf.Write(dockerLogFrame(2, "world\n"))
			_, _ = w.Write(buf.Bytes())
		case r.Method == http.MethodGet && r.URL.Path == "/containers/cid123/json":
			_, _ = w.Write([]byte(`{"State":{"Running":false,"ExitCode":7}}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/containers/cid123":
			mu.Lock()
			removed = true
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rt, err := container.NewDockerRuntime(util.RunnerDockerConfig{
		Host:                "tcp://" + strings.TrimPrefix(server.URL, "http://"),
		PullPolicy:          "if-not-present",
		PollIntervalSeconds: 1,
		CleanupGraceSeconds: 2,
	})
	mustNoError(t, err)

	var lines []string
	code, err := rt.Run(context.Background(), container.Spec{
		Image:   "img:1",
		Command: []string{"echo", "hi"},
		Env:     map[string]string{"A": "1"},
		Binds:   []container.Bind{{HostPath: "/host", ContainerPath: "/work"}},
		WorkDir: "/work",
		Labels:  map[string]string{"task": "42"},
	}, func(line string) {
		lines = append(lines, line)
	})
	mustNoError(t, err)
	if code != 7 {
		t.Fatalf("want exit code 7, got %d", code)
	}
	time.Sleep(100 * time.Millisecond)
	if len(lines) < 2 || lines[0] != "hello" || lines[1] != "world" {
		t.Fatalf("unexpected log lines: %v", lines)
	}

	mu.Lock()
	defer mu.Unlock()
	if created == nil {
		t.Fatal("container was not created")
	}
	if created["Image"] != "img:1" || created["WorkingDir"] != "/work" {
		t.Fatalf("unexpected create body: %v", created)
	}
	env, _ := created["Env"].([]any)
	found := false
	for _, e := range env {
		if e == "A=1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("env not passed: %v", env)
	}
	hc, _ := created["HostConfig"].(map[string]any)
	binds, _ := hc["Binds"].([]any)
	if len(binds) != 1 || binds[0] != "/host:/work" {
		t.Fatalf("bind not passed: %v", hc)
	}
	if !removed {
		t.Fatal("container was not removed after run")
	}
}

func TestDockerRuntime_KillOnCancel(t *testing.T) {
	var killed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/images/"):
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/containers/create":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"cid999"}`))
		case r.URL.Path == "/containers/cid999/start":
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/containers/cid999/logs":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/containers/cid999/json":
			if killed.Load() {
				_, _ = w.Write([]byte(`{"State":{"Running":false,"ExitCode":137}}`))
			} else {
				_, _ = w.Write([]byte(`{"State":{"Running":true,"ExitCode":0}}`))
			}
		case r.Method == http.MethodPost && r.URL.Path == "/containers/cid999/kill":
			killed.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rt, err := container.NewDockerRuntime(util.RunnerDockerConfig{
		Host: "tcp://" + strings.TrimPrefix(server.URL, "http://"), PollIntervalSeconds: 1, CleanupGraceSeconds: 1,
	})
	mustNoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err = rt.Run(ctx, container.Spec{Command: []string{"sleep", "100"}}, nil)
	if err == nil {
		t.Fatal("expected context error after cancel")
	}
	if !killed.Load() {
		t.Fatal("container should be killed when context is cancelled")
	}
}

func TestK8sRuntime_Run(t *testing.T) {
	var mu sync.Mutex
	var podSpec map[string]any
	pollCount := 0
	deleted := false
	sawAuth := false

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer test-token" {
			mu.Lock()
			sawAuth = true
			mu.Unlock()
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/semaphore/pods":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			podSpec = body
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"kind":"Pod"}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/log"):
			_, _ = w.Write([]byte("line1\nline2\n"))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pods/"):
			mu.Lock()
			pollCount++
			n := pollCount
			mu.Unlock()
			if n < 2 {
				_, _ = w.Write([]byte(`{"status":{"phase":"Running"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":{"phase":"Succeeded","containerStatuses":[{"state":{"terminated":{"exitCode":0}}}]}}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/pods/"):
			mu.Lock()
			deleted = true
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"kind":"Status"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	content := "apiVersion: v1\nkind: Config\ncurrent-context: test\nclusters:\n- name: c\n  cluster:\n    server: " + server.URL + "\nusers:\n- name: u\n  user:\n    token: test-token\ncontexts:\n- name: test\n  context:\n    cluster: c\n    user: u\n    namespace: semaphore\n"
	mustNoError(t, os.WriteFile(kubeconfig, []byte(content), 0o600))

	rt, err := container.NewK8sRuntime(util.RunnerK8sConfig{
		KubeconfigPath: kubeconfig, Namespace: "semaphore", Image: "img:1",
		ServiceAccount: "default", PollIntervalSeconds: 1, CleanupGraceSeconds: 1,
	})
	mustNoError(t, err)

	var lines []string
	code, err := rt.Run(context.Background(), container.Spec{
		Command: []string{"ansible-playbook", "site.yml"},
		Env:     map[string]string{"B": "2"},
		Binds:   []container.Bind{{HostPath: "/tmp/proj", ContainerPath: "/tmp/proj"}},
		WorkDir: "/tmp/proj/repo",
	}, func(line string) {
		lines = append(lines, line)
	})
	mustNoError(t, err)
	if code != 0 {
		t.Fatalf("want exit code 0, got %d", code)
	}
	time.Sleep(150 * time.Millisecond)
	if len(lines) < 2 || lines[0] != "line1" || lines[1] != "line2" {
		t.Fatalf("unexpected pod log lines: %v", lines)
	}

	mu.Lock()
	defer mu.Unlock()
	if !sawAuth {
		t.Fatal("bearer token not sent")
	}
	if !deleted {
		t.Fatal("pod was not deleted after run")
	}
	spec, _ := podSpec["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	if len(containers) != 1 {
		t.Fatalf("unexpected containers: %v", containers)
	}
	c0, _ := containers[0].(map[string]any)
	if c0["image"] != "img:1" || c0["workingDir"] != "/tmp/proj/repo" {
		t.Fatalf("unexpected container: %v", c0)
	}
	volumes, _ := spec["volumes"].([]any)
	if len(volumes) != 1 {
		t.Fatalf("host bind not mounted: %v", volumes)
	}
	vol, _ := volumes[0].(map[string]any)
	hp, _ := vol["hostPath"].(map[string]any)
	if hp["path"] != "/tmp/proj" {
		t.Fatalf("unexpected hostPath: %v", hp)
	}
}
