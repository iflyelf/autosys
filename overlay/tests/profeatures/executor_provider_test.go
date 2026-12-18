package profeatures

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/semaphoreui/semaphore/db"
	dockerexec "github.com/semaphoreui/semaphore/pro/services/tasks/docker"
	k8sexec "github.com/semaphoreui/semaphore/pro/services/tasks/k8s"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/tasks"
	"github.com/semaphoreui/semaphore/util"
)

func newTestExecutorArgs() (db.Task, db.Template, db.Inventory, db.Repository, db.Environment) {
	return db.Task{ID: 1, ProjectID: 1, TemplateID: 1},
		db.Template{ID: 1, ProjectID: 1, App: db.AppBash},
		db.Inventory{ID: 1, ProjectID: 1},
		db.Repository{ID: 1, ProjectID: 1},
		db.Environment{ID: 1, ProjectID: 1}
}

func TestExecutorProvidersWiring(t *testing.T) {
	// Docker provider: 构造成功且支持注入 outputs 收集器
	dockerProvider, err := dockerexec.NewProvider(util.RunnerDockerConfig{Host: "unix:///var/run/docker.sock"})
	mustNoError(t, err)
	collectorAware, ok := dockerProvider.(interface {
		SetTaskOutputsCollector(pro_interfaces.TaskOutputsCollector)
	})
	if !ok {
		t.Fatal("docker provider must accept a task outputs collector")
	}
	collectorAware.SetTaskOutputsCollector(nil)

	task, template, inventory, repository, environment := newTestExecutorArgs()
	exec, err := dockerProvider.NewExecutor(task, template, inventory, repository, environment, "", nil)
	mustNoError(t, err)
	if exec == nil || exec.Async() {
		t.Fatal("docker provider returned an unexpected executor")
	}
	if _, ok = exec.(tasks.OutputsProvider); !ok {
		t.Fatal("container executor must expose task outputs")
	}

	// 非法的 docker host 在启动阶段暴露
	_, err = dockerexec.NewProvider(util.RunnerDockerConfig{Host: "ftp://invalid"})
	if err == nil {
		t.Fatal("unsupported docker host must fail provider construction")
	}

	// K8s provider: 缺少 kubeconfig 且不在集群内时报错
	if _, err = k8sexec.NewProvider(util.RunnerK8sConfig{KubeconfigPath: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("missing kubeconfig must fail provider construction")
	}
	if _, err = k8sexec.NewProvider(util.RunnerK8sConfig{}); err == nil {
		t.Fatal("provider outside a cluster without kubeconfig must fail")
	}

	// 合法 kubeconfig 可以构造 provider 与执行器
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	content := "apiVersion: v1\nkind: Config\ncurrent-context: t\nclusters:\n- name: c\n  cluster:\n    server: https://127.0.0.1:6443\nusers:\n- name: u\n  user:\n    token: tok\ncontexts:\n- name: t\n  context:\n    cluster: c\n    user: u\n"
	mustNoError(t, os.WriteFile(kubeconfig, []byte(content), 0o600))

	k8sProvider, err := k8sexec.NewProvider(util.RunnerK8sConfig{KubeconfigPath: kubeconfig, Namespace: "semaphore"})
	mustNoError(t, err)
	if _, ok = k8sProvider.(interface {
		SetTaskOutputsCollector(pro_interfaces.TaskOutputsCollector)
	}); !ok {
		t.Fatal("k8s provider must accept a task outputs collector")
	}
	exec2, err := k8sProvider.NewExecutor(task, template, inventory, repository, environment, "", nil)
	mustNoError(t, err)
	if exec2 == nil || exec2.Async() {
		t.Fatal("k8s provider returned an unexpected executor")
	}
}
