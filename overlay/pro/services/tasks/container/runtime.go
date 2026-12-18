// Package container 提供把任务命令放到隔离环境中执行（Docker 容器或 Kubernetes Pod）的运行时客户端。
// 每个任务在独立的容器/Pod 中运行，日志按行回调，支持取消与清理。
package container

import "context"

// Bind 是把宿主机路径挂载进容器的目录绑定。
type Bind struct {
	HostPath      string
	ContainerPath string
	ReadOnly      bool
}

// Spec 描述一次隔离执行。
type Spec struct {
	Image   string
	Command []string
	Env     map[string]string
	Binds   []Bind
	WorkDir string
	Labels  map[string]string
}

// Runtime 是容器运行时的统一接口（Docker / Kubernetes 各一个实现）。
type Runtime interface {
	// Run 启动任务并阻塞到结束，返回退出码；输出按行回调给 onLine。
	// ctx 取消时应停止并清理容器/Pod。
	Run(ctx context.Context, spec Spec, onLine func(line string)) (exitCode int, err error)
	// Kill 立即终止当前正在运行的容器/Pod（用于任务被取消）。
	Kill(ctx context.Context) error
	// Close 释放运行时持有的资源。
	Close() error
}
