package tasks

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/db_lib"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pro/services/tasks/container"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
)

const containerPathEnv = "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// ContainerExecutor 在隔离环境 (Docker 容器或 Kubernetes Pod) 中执行任务:
//   - 准备工作 (克隆仓库、安装密钥、inventory、变量文件、backend.tf、outputs 文件) 复用 LocalExecutor.Prepare;
//   - 实际运行 ansible-playbook / terraform / shell 命令时交给 container.Runtime 在容器或 Pod 中执行;
//   - 项目临时目录与 SSH agent 所在的 TmpPath 以相同路径挂载进容器, 因此所有路径与环境变量保持一致。
type ContainerExecutor struct {
	local   *LocalExecutor
	runtime container.Runtime

	mu         sync.Mutex
	running    bool
	killed     bool
	lastStatus task_logger.TaskStatus
	cancel     context.CancelFunc
}

func NewContainerExecutor(
	rt container.Runtime,
	task db.Task,
	template db.Template,
	inventory db.Inventory,
	repository db.Repository,
	environment db.Environment,
	jwt string,
	hostConfigs []db.HostConfig,
	keyInstaller db_lib.AccessKeyInstaller,
	repoLock *KeyLock,
	outputsCollector pro_interfaces.TaskOutputsCollector,
) *ContainerExecutor {
	repository = withEffectiveBranch(repository, template, task)
	local := &LocalExecutor{
		Task:             task,
		Template:         template,
		Inventory:        inventory,
		Repository:       repository,
		Environment:      environment,
		Secret:           task.Secret,
		KeyInstaller:     keyInstaller,
		App:              db_lib.CreateApp(template, repository, inventory, nil),
		JWT:              jwt,
		RepoLock:         repoLock,
		HostConfigs:      hostConfigs,
		OutputsCollector: outputsCollector,
	}
	return &ContainerExecutor{local: local, runtime: rt}
}

func (e *ContainerExecutor) Prepare(username string, incomingVersion *string, alias string) error {
	return e.local.Prepare(username, incomingVersion, alias)
}

func (e *ContainerExecutor) SetLogger(logger task_logger.Logger) {
	e.local.SetLogger(logger)
	logger.AddStatusListener(func(status task_logger.TaskStatus) {
		e.mu.Lock()
		e.lastStatus = status
		e.mu.Unlock()
	})
}

func (e *ContainerExecutor) SetStatus(status task_logger.TaskStatus) {
	e.mu.Lock()
	e.lastStatus = status
	e.mu.Unlock()
	e.local.SetStatus(status)
}

func (e *ContainerExecutor) Cleanup() {
	e.local.Cleanup()
}

func (e *ContainerExecutor) Outputs() *string {
	return e.local.Outputs()
}

func (e *ContainerExecutor) Async() bool {
	return false
}

func (e *ContainerExecutor) IsKilled() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.killed
}

// Kill 终止当前容器/Pod 中的任务。
func (e *ContainerExecutor) Kill() {
	e.mu.Lock()
	if e.killed {
		e.mu.Unlock()
		return
	}
	e.killed = true
	cancel := e.cancel
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	ctx, c := context.WithTimeout(context.Background(), 15*time.Second)
	defer c()
	_ = e.runtime.Kill(ctx)
}

func (e *ContainerExecutor) Run(username string, incomingVersion *string, alias string) error {
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return errors.New("container executor has already been run")
	}
	e.running = true
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	killed := e.killed
	e.mu.Unlock()
	defer cancel()
	defer e.local.Cleanup()

	if killed {
		e.SetStatus(task_logger.TaskStoppedStatus)
		return nil
	}

	if err := e.local.Prepare(username, incomingVersion, alias); err != nil {
		return err
	}
	if len(e.local.preparedInputs) > 0 {
		e.local.Log("Interactive prompts are not supported in container mode; prompt answers were ignored")
	}

	code, err := e.execute(ctx)
	if err != nil {
		if e.IsKilled() || ctx.Err() != nil {
			e.SetStatus(task_logger.TaskStoppedStatus)
			return nil
		}
		return err
	}
	if e.IsKilled() || ctx.Err() != nil {
		e.SetStatus(task_logger.TaskStoppedStatus)
		return nil
	}
	if code != 0 {
		return fmt.Errorf("container task exited with code %d", code)
	}
	return e.local.collectOutputs()
}

func (e *ContainerExecutor) execute(ctx context.Context) (int, error) {
	spec, err := e.buildSpec()
	if err != nil {
		return -1, err
	}
	logLine := func(line string) {
		e.local.Log(line)
	}
	switch e.local.Template.App {
	case db.AppTerraform, db.AppTofu, db.AppTerragrunt:
		return e.runTerraform(ctx, spec, logLine)
	default:
		return e.runtime.Run(ctx, spec, logLine)
	}
}

// containerEnv 把 Prepare 生成的环境变量转成 map, 并去掉宿主机专属的路径类变量。
func containerEnv(env []string) map[string]string {
	skip := map[string]bool{
		"PATH": true, "PWD": true, "OLDPWD": true, "VIRTUAL_ENV": true,
		"PYTHONHOME": true, "LD_LIBRARY_PATH": true, "SHLVL": true, "_": true,
	}
	result := map[string]string{"PATH": strings.TrimPrefix(containerPathEnv, "PATH=")}
	for _, item := range env {
		key, value, ok := strings.Cut(item, "=")
		if !ok || key == "" || skip[key] {
			continue
		}
		result[key] = value
	}
	return result
}

func (e *ContainerExecutor) buildSpec() (container.Spec, error) {
	local := e.local
	template := local.Template
	repoRoot := local.Repository.GetFullPath(template.ID)
	workDir := repoRoot
	if template.WorkingDirectory != nil && *template.WorkingDirectory != "" {
		workDir = filepath.Join(repoRoot, *template.WorkingDirectory)
	}

	tmpPath := util.Config.TmpPath
	binds := make([]container.Bind, 0, 3)
	if tmpPath != "" {
		// TmpPath 包含项目临时目录 (仓库、inventory、outputs 文件) 与 SSH agent socket
		binds = append(binds, container.Bind{HostPath: tmpPath, ContainerPath: tmpPath})
	}
	if !strings.HasPrefix(repoRoot, tmpPath+string(filepath.Separator)) && repoRoot != tmpPath {
		// 本地目录类型的仓库
		binds = append(binds, container.Bind{HostPath: repoRoot, ContainerPath: repoRoot, ReadOnly: true})
	}

	env := containerEnv(local.preparedEnv)
	spec := container.Spec{
		Env:     env,
		Binds:   binds,
		WorkDir: workDir,
		Labels: map[string]string{
			"semaphore.task.id":   strconv.Itoa(local.Task.ID),
			"semaphore.project.id": strconv.Itoa(template.ProjectID),
		},
	}

	switch template.App {
	case db.AppAnsible:
		spec.Command = append([]string{"ansible-playbook"}, local.preparedArgsMap["default"]...)
	case db.AppTerraform, db.AppTofu, db.AppTerragrunt:
		spec.WorkDir = filepath.Join(repoRoot, strings.TrimPrefix(template.Playbook, "/"))
		spec.Command = []string{string(template.App)}
	default:
		cmd, args := shellCommand(template.App)
		spec.Command = append([]string{cmd}, append(args, local.preparedArgsMap["default"]...)...)
	}
	return spec, nil
}

// shellCommand 与 db_lib.ShellApp.makeShellCmd 保持一致, 返回容器内执行的命令与固定参数。
func shellCommand(app db.TemplateApp) (string, []string) {
	command := string(app)
	var args []string
	switch app {
	case db.AppBash:
		command = "bash"
	case db.AppPython:
		command = "python3"
	case db.AppPowerShell:
		command = "powershell"
		args = []string{"-File"}
	}
	if configured, ok := util.Config.Apps[string(app)]; ok {
		if configured.AppPath != "" {
			command = configured.AppPath
		}
		if configured.AppArgs != nil {
			args = configured.AppArgs
		}
	}
	return command, args
}

// runTerraform 按 TerraformApp 的阶段顺序在容器里执行 init -> workspace -> plan -> (确认) -> apply。
func (e *ContainerExecutor) runTerraform(ctx context.Context, base container.Spec, logLine func(string)) (int, error) {
	local := e.local
	params, _ := local.preparedParams.(*db.TerraformTaskParams)
	tplParams, _ := local.preparedTplParams.(*db.TerraformTemplateParams)
	if params == nil {
		params = &db.TerraformTaskParams{}
	}
	if tplParams == nil {
		tplParams = &db.TerraformTemplateParams{}
	}
	runStage := func(stage string, extraArgs []string, watch func(string)) (int, error) {
		spec := base
		spec.Command = append([]string{string(local.Template.App), stage}, extraArgs...)
		line := logLine
		if watch != nil {
			line = func(s string) {
				watch(s)
				logLine(s)
			}
		}
		return e.runtime.Run(ctx, spec, line)
	}

	// 1. init
	initArgs := []string{"-lock=false"}
	if params.Upgrade {
		initArgs = append(initArgs, "-upgrade")
	}
	if params.Reconfigure {
		initArgs = append(initArgs, "-reconfigure")
	} else {
		initArgs = append(initArgs, "-migrate-state")
	}
	initArgs = append(initArgs, local.preparedArgsMap["init"]...)
	if code, err := runStage("init", initArgs, nil); err != nil || code != 0 {
		return code, err
	}
	if e.IsKilled() {
		return 0, nil
	}

	// 2. workspace 选择 (支持 workspace 时)
	if workspace := local.Inventory.Inventory; workspace != "" {
		if code, err := runStage("workspace", []string{"list"}, nil); err == nil && code == 0 {
			if code, err = runStage("workspace", []string{"select", "-or-create=true", workspace}, nil); err != nil || code != 0 {
				return code, err
			}
		}
	}

	// 3. plan
	planArgs := local.preparedArgsMap["plan"]
	if planArgs == nil {
		planArgs = local.preparedArgsMap["apply"]
	}
	if planArgs == nil {
		planArgs = local.preparedArgsMap["default"]
	}
	noChanges := false
	planFull := append([]string{"-lock=false"}, planArgs...)
	if code, err := runStage("plan", planFull, func(line string) {
		if strings.Contains(line, "No changes.") {
			noChanges = true
		}
	}); err != nil || code != 0 {
		return code, err
	}
	if e.IsKilled() {
		return 0, nil
	}
	if noChanges || params.Plan {
		return 0, nil
	}

	// 4. apply (或等待人工确认)
	applyArgs := local.preparedArgsMap["apply"]
	if applyArgs == nil {
		applyArgs = local.preparedArgsMap["default"]
	}
	autoApprove := tplParams.AutoApprove || (tplParams.AllowAutoApprove && params.AutoApprove)
	if !autoApprove {
		e.SetStatus(task_logger.TaskWaitingConfirmation)
		if err := e.waitForConfirmation(ctx); err != nil {
			if errors.Is(err, errTaskRejected) {
				e.SetStatus(task_logger.TaskFailStatus)
			}
			return 0, err
		}
		e.SetStatus(task_logger.TaskRunningStatus)
	}
	fullApply := append([]string{"-auto-approve", "-lock=false"}, applyArgs...)
	return runStage("apply", fullApply, nil)
}

var errTaskRejected = errors.New("task rejected by user")

// waitForConfirmation 等待任务被确认或拒绝 (由 TaskRunner 的状态监听驱动)。
func (e *ContainerExecutor) waitForConfirmation(ctx context.Context) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		e.mu.Lock()
		status := e.lastStatus
		e.mu.Unlock()
		switch status {
		case task_logger.TaskConfirmed:
			return nil
		case task_logger.TaskRejected:
			return errTaskRejected
		case task_logger.TaskStoppingStatus, task_logger.TaskStoppedStatus:
			return context.Canceled
		}
		if e.IsKilled() {
			return context.Canceled
		}
	}
}
