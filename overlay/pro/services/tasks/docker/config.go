// Package docker 提供基于 Docker Engine API 的 ExecutorProvider:
// 每个任务在独立的临时容器中执行, 仓库与密钥等准备工作复用本地执行器的 Prepare。
package docker

import (
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/db_lib"
	"github.com/semaphoreui/semaphore/pkg/ssh"
	"github.com/semaphoreui/semaphore/pro/services/tasks/container"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/tasks"
	"github.com/semaphoreui/semaphore/util"
)

type provider struct {
	runtime          container.Runtime
	keyInstaller     db_lib.AccessKeyInstaller
	repoLock         *tasks.KeyLock
	outputsCollector pro_interfaces.TaskOutputsCollector
}

// NewProvider 构造 Docker 执行器提供者; 配置错误 (如无法识别的 daemon 地址) 在 runner 启动时暴露。
func NewProvider(cfg util.RunnerDockerConfig) (tasks.ExecutorProvider, error) {
	rt, err := container.NewDockerRuntime(cfg)
	if err != nil {
		return nil, err
	}
	return &provider{
		runtime:      rt,
		keyInstaller: &ssh.KeyInstaller{},
		repoLock:     &tasks.KeyLock{},
	}, nil
}

// SetTaskOutputsCollector 让容器任务同样支持工作流输出收集。
func (p *provider) SetTaskOutputsCollector(collector pro_interfaces.TaskOutputsCollector) {
	p.outputsCollector = collector
}

func (p *provider) NewExecutor(
	task db.Task,
	template db.Template,
	inventory db.Inventory,
	repository db.Repository,
	environment db.Environment,
	jwt string,
	hostConfigs []db.HostConfig,
) (tasks.Executor, error) {
	return tasks.NewContainerExecutor(
		p.runtime, task, template, inventory, repository, environment,
		jwt, hostConfigs, p.keyInstaller, p.repoLock, p.outputsCollector,
	), nil
}
