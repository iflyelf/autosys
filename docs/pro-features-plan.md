# autosys 自研增强功能总体规划

> 目标：在不依赖 Semaphore PRO 私有模块的前提下，自行实现在开源版里被
> `features.*` 开关屏蔽、由 `pro/` 目录下空实现（stub）占位的功能。
>
> 状态：实施中（按模块逐个自研实现，进度见下表）。日期：2026-12。

## 0. 实施进度

实现全部放在 [`overlay/`](../overlay) 目录，构建时由 [`scripts/apply-overlay.js`](../scripts/apply-overlay.js)
覆盖到上游对应占位文件；不改动或最小改动上游文件，上游升级只需照常执行。

| 能力 | 状态 | overlay 文件 | 验证 |
|------|------|-------------|------|
| overlay 构建机制、CI Go 单测 | ✅ 完成 | `<autosys>/scripts/apply-overlay.js`、`.github/workflows/go-test.yml` | 构建与 `go test ./...` 通过 |
| 功能开关（自托管授权，默认全开） | ✅ 完成 | `pro/pkg/features/features.go`、`pro/services/server/subscription_svc.go`、`pro/api/subscriptions.go` | 上游 api/services/db 测试全通过 |
| 审计日志筛选 / 导出（CSV、JSONL） | ✅ 完成 | `pro/api/audit.go`、`db/audit_filter.go`、`db/sql/audit_event_filter.go`(+测试) | 新增 SQL 单测 + 上游审计接口测试通过 |
| 自定义角色 / 全局角色 | ✅ 完成 | `pro/api/roles.go`、`pro/api/global_roles.go`、`pro/db/sql/global_role.go`、`pro/db/factory/factory.go`、`tests/profeatures/global_role_test.go` | 存储单测 + 上游全量 `go test ./...` 通过 |
| 角色映射 / 登录同步 | ✅ 完成 | `pro/api/role_mappings.go`、`pro/db/sql/role_mapping.go`、`pro/services/server/role_sync_svc.go`、`tests/profeatures/role_mapping_test.go`、`role_sync_test.go` | 存储/claim 解析单测通过 |
| Terraform 库存（state / alias）与 HTTP backend | ✅ 完成 | `pro/api/projects/terraform_inventory.go`、`pro/db/sql/terraform_inventory.go`、`pro/api/terraform.go`、`tests/profeatures/terraform_test.go` | 存储 + HTTP backend 协议（Basic 认证、状态读写、LOCK/UNLOCK、任务别名）+ API 单测通过 |
| 项目级 Runner | ✅ 完成 | `pro/api/projects/runners.go`、`tests/profeatures/runners_test.go` | CRUD、跨项目隔离、标签、注册令牌、全局 Runner 隔离测试通过 |
| Secret Storage（Vault / OpenBao / AWS SM / Azure KV / DVLS） | ✅ 完成 | `pro/services/server/secret_storage_svc.go`、`secret_backend.go`、`access_key_serializer_{vault,aws_sm,azure_kv,dvls}.go`、`tests/profeatures/secret_storage_test.go`、`secret_backends_test.go` | 四个后端（Vault 用本地假服务，其余用协议假服务）序列化/反序列化/删除/列表 + 项目级与环境级同步测试通过 |
| Task 输出 / 阶段解析 / 任务摘要 | ✅ 完成 | `pro/services/tasks/task_outputs_factory.go`（含 Ansible 回调插件）、`pro/pkg/stage_parsers/next_step.go`、`pro/db/sql/ansible_task.go`、`tests/profeatures/task_summary_test.go` | outputs 收集/校验/合并 + Ansible 主机统计与失败任务解析测试通过；Terraform 阶段行暂未生成 |
| Docker 执行器 / K8s 执行器 | ✅ 完成 | `services/tasks/container_executor.go`（复用 LocalExecutor.Prepare，在容器/Pod 中执行 Ansible/Shell/Terraform 并支持确认流程与 outputs）、`pro/services/tasks/container/{runtime,docker,k8s}.go`、`pro/services/tasks/docker/config.go`、`pro/services/tasks/k8s/config.go`、`tests/profeatures/{container_runtime,executor_provider}_test.go` | 运行时客户端用协议假服务测试、Provider 接线测试通过；**未在真实 Docker/K8s 环境端到端验证** |
| Workflows 工作流 | ✅ 完成 | `pro/db/Workflow.go`、`pro/db/sql/workflow.go`、`pro/services/server/workflow_svc.go`、`workflow_inputs.go`、`workflow_reconciler.go`、`pro/api/projects/workflows.go`、`pro/db/factory/factory.go`、`tests/profeatures/workflow_{store,engine,http}_test.go` | 存储层（模板/修订图/运行/审批/延时/条件更新）+ 编排引擎（顺序/分支/变量与输出传递/审批/延时/停止/恢复/对账）+ HTTP 接口联调单测通过；`go build ./... && go test ./...` 全通过 |
| HA 高可用（Redis：单机 / Sentinel / Cluster） | ✅ 完成 | `pro/pkg/haredis/{client,keys,cluster}.go`（自研 RESP2 客户端/连接池/TLS/Sentinel/PubSub + Redis Cluster 槽位路由/MOVED-ASK 重定向/跨节点 SCAN 与 INFO 汇总）、`scripts/apply-patches.js` 中 `ha.engine=redis_cluster` 与 `ha.redis_cluster.*` 配置、`pro/services/ha/*.go`、`pro/services/tasks/{task_state_store_factory,redis_task_state_store}.go`、`tests/profeatures/ha_{redis,task_state}_test.go` | 内置假 RESP 服务单测覆盖 Redis/Sentinel/Cluster 路由与重定向、节点心跳与过期、孤儿任务清理、集群面板、工作流锁、审计租约、计划去重、WebSocket 广播、Runner 缓存跨节点失效与 Redis 任务状态；`scripts/ha-verify.sh` 用真实 Redis 7 起单机 / Sentinel / Cluster 三种环境 + 双节点 HA 镜像端到端验证 `/api/cluster`（节点心跳、Redis 汇总）；另用真实 Redis 验证 Sentinel 故障转移 (主库被杀后客户端自动重连新主库)。**已知限制**：完整审计导出 worker 仍为上游占位（仅实现租约）；支持单机、Sentinel、Cluster 三种 Redis 模式（Cluster 仅支持 0 号库）；真实 Sentinel 故障转移未纳入自动化 CI |

### 功能开关说明

`pro/pkg/features/features.go` 的 `GetFeatures(user, plan)`：

- `plan` 为空（无授权）时返回空功能集，保持上游语义；
- 自托管授权计划（`enterprise_selfhosted`）下返回 autosys 已实现的全部功能；
- 可用环境变量 `AUTOSYS_FEATURES_DISABLED=workflows,docker_executor` 在部署层面逐项关闭；
- 授权服务 `subscription_svc` 报告不自毁、不过期的自托管授权，不限用户数 / Runner 数。

## 1. 背景与边界

- 上游 [semaphoreui/semaphore](https://github.com/semaphoreui/semaphore) 以 MIT 许可发布，
  仓库里 `pro/`、`pro_interfaces/` 下的文件是**开源骨架**：接口、路由、控制器和前端页面都在，
  但服务实现是返回 404 / 空值的占位代码；
- 真正的 PRO 实现在私有仓库 `semaphorepro-module`，需要商业授权才能拉取；
- 本规划全部采用**独立实现**，不引用、不复制私有仓库代码，仅依据 MIT 骨架里的接口定义和
  前端调用契约编写；实现后同样以 MIT 发布。

### 1.1 已经存在、可以直接复用的部分

| 层 | 现状 | 说明 |
|----|------|------|
| 前端 UI | ✅ 基本齐全 | 工作流编辑器/运行页/统计、角色管理、审计日志筛选、Runner 管理、Secret Storage、Terraform 库存等页面和路由均已存在，由 `features.*` 控制显隐 |
| 接口契约 | ✅ 已定义 | `pro_interfaces/*.go` 定义了 Feature 开关、Workflow、SecretStorage、TaskOutputs 等接口；`pro/api/*.go` 是路由处理器的占位实现，签名固定 |
| 权限模型 | ✅ 已定义 | `db/role*.go`、角色类型、权限常量（如 `CanReadGlobalAudit`）、`global_role` / `role_mapping` 等表都在 |
| 数据库 | ✅ 表已建 | 迁移脚本已建好 `project__workflow_*`、`role`、`global_role`、`project__secret_storage`、`project__terraform_inventory_*`、`runner` 等表，基础版本基本不需要新增迁移 |
| 系统信息接口 | ✅ 已提供 | `/api/system/info` 返回 `features` 对象，前端据此开关功能 |

所以**主要工作集中在 Go 后端**：写真实的服务实现、仓储查询和接口逻辑，然后把对应功能开关返回 `true`。

### 1.2 现状对照（谁在占位）

| 功能 | 占位位置 | 已有可复用部分 |
|------|---------|---------------|
| 审计日志过滤/导出 | `pro/api/audit.go`、`pro/services/server/audit_exporter.go` | `api/audit_log.go`（分页查询 + 事件模型 + 中间件）、`util/config_audit.go`（Splunk HEC/Syslog 配置项） |
| 自定义角色/全局角色 | `pro/api/roles.go`、`pro/api/global_roles.go`、`pro/api/role_mappings.go`、`pro/db/sql/global_role.go`、`role_mapping.go`、`pro/services/server/role_sync_svc.go` | `db/role*.go` 接口和表、`web/src/views/Roles.vue`、`RoleMappings.vue`、`web/src/lib/role-permissions.js` |
| 项目级 Runner | `pro/api/projects/runners.go` | 全局 Runner 的完整实现（`db/sql/global_runner.go`、`api/runners/`）、`runner` 表 |
| Task 摘要 | `pro_interfaces/task_outputs.go`、`pro/services/tasks/task_outputs_factory.go` | 任务日志、`AnsibleStageView.vue` 中的摘要展示区 |
| Secret Storage | `pro/services/server/secret_storage_svc.go`、`access_key_serializer_{vault,aws_sm,azure_kv,dvls}.go` | `api/projects/secret_storages.go`（接口已写了一半）、`project__secret_storage` / `project__secret_sync*` 表 |
| Terraform Backend | `pro/api/terraform.go`、`pro/api/projects/terraform_inventory.go`、`pro/db/sql/terraform_inventory.go` | `project__terraform_inventory_*` 表、前端 Terraform 库存页面 |
| Docker 执行器 | `pro/services/tasks/docker/config.go` | 本地执行器 `services/tasks/local_executor.go`（执行流程参考） |
| K8s 执行器 | `pro/services/tasks/k8s/config.go` | 同上 |
| Workflows | `pro/db/sql/workflow.go`、`pro/services/server/workflow_svc.go`、`pro/api/projects/workflows.go`、`pro/pkg/stage_parsers/next_step.go` | 全部表、`db/Workflow.go` 接口、完整前端（编辑器、运行图、统计、历史） |
| HA | `pro/services/ha/ha.go`、`pro_interfaces/ha.go` | Redis 配置项、任务锁相关接口 |

## 2. 代码组织：overlay 机制

### 2.1 为什么不直接改上游

当前 `autosys` 仓库的构建方式是：拉取上游源码 → `scripts/apply-patches.js` 打定制补丁 → 编译。
这能保证"永远跟随上游最新版"。自研功能再继续往 `apply-patches.js` 里塞大块源码会失控，因此新增一层：

```
autosys/
├── overlay/                      # 新增：按上游相对路径存放自研实现文件
│   ├── pro/api/roles.go          #   覆盖上游占位文件
│   ├── pro/services/server/...
│   └── ...
├── scripts/apply-overlay.js      # 新增：把 overlay/ 复制到上游源码（在 patch 之前）
└── ...
```

构建流程变为：

```
git fetch 上游版本
  → node scripts/apply-overlay.js /src overlay/     # 覆盖占位文件
  → node scripts/apply-patches.js /src              # 品牌/中文/路径等定制补丁
  → node scripts/merge-i18n.js ...
  → 编译
```

### 2.2 overlay 的使用原则

1. **只覆盖占位文件**，不改上游核心业务文件；必须改核心文件（如 `api/router.go`、`cli/cmd/root.go` 装配）时走 `apply-patches.js` 的显式规则，命中失败即构建失败；
2. overlay 里放**完整文件**而不是 diff，文件头部加 `// autosys overlay: 自研实现，见 docs/pro-features-plan.md` 标明来源；
3. 新增功能受配置开关控制：`GetFeatures()` 返回我们已实现的功能，同时支持 `config.json` 里 `custom_features` 逐项关闭，出问题可一键回退；
4. 数据库尽量**不新增迁移**；确实需要时用新的迁移版本号并单独记录，升级上游出现版本号冲突时手工合并（见 6.2）。

### 2.3 功能开关

`pro/pkg/features/features.go` 目前是：

```go
func GetFeatures(user *db.User, plan string) pro_interfaces.Features {
    return pro_interfaces.Features{}
}
```

overlay 版本改为：

```go
func GetFeatures(user *db.User, plan string) pro_interfaces.Features {
    if plan != "" { /* 若将来接入正式授权，优先使用授权功能表 */ }
    return implementedFeatures()   // 我们自研已实现的功能逐个置 true，可被配置开关屏蔽
}
```

前端不用改任何代码：`/api/system/info` 返回 `features` 后，各页面入口、按钮、过滤条件自动出现。

## 3. 功能设计

难度与工作量估算（人日，含单元测试与联调；前端基本不需要改，已计入少量适配）：

| 功能 | 难度 | 估算 | 主要风险 |
|------|------|------|---------|
| 审计日志过滤/导出 | ⭐ | 3~5 | 低 |
| 自定义角色/全局角色 | ⭐⭐ | 5~8 | 改动鉴权点，回归面大 |
| Task 摘要 | ⭐⭐ | 3~5 | 低 |
| Terraform Backend | ⭐⭐ | 4~6 | 配置下发的格式兼容 |
| 项目级 Runner | ⭐⭐ | 4~6 | 与全局 Runner 兼容 |
| Secret Storage | ⭐⭐⭐ | 每个后端 3~5 | 安全敏感、需加密与审计 |
| Docker 执行器 | ⭐⭐⭐⭐ | 10~15 | 执行层隔离、日志/退出码回传 |
| K8s 执行器 | ⭐⭐⭐⭐⭐ | 10~15 | 依赖集群、状态同步复杂 |
| Workflows | ⭐⭐⭐⭐⭐ | 25~40 | 编排引擎、并发、UI 联调 |
| HA | ⭐⭐⭐⭐⭐ | 15~25 | 多节点一致性、会话、定时任务选主 |

### 3.1 审计日志过滤 / 导出（建议首个）

- **现状**：`/api/audit/events` 只支持 `before` / `after` 分页，带其他参数时走到被占位的过滤处理器；`/api/audit/events/export` 返回 404；`AuditLog.vue` 的筛选表单和导出按钮已存在但被 `features.audit_log_filters` 禁用。
- **实现**：
  - `pro/api/audit.go` 的 `GetEvents`：解析时间范围、事件类型 `kind`、目标类型/ID、操作人、结果等查询参数，拼接到 `audit_event` 表查询（`audit_event_list.go` 里已有基础列表查询可复用）；
  - `ExportEvents`：同样的过滤条件，流式输出 CSV 或 JSONL（`Accept` 或 `format` 参数区分），配合 `Content-Disposition` 下载；分页读取避免大结果集占内存；
  - `audit_exporter.go`：实现可选的外部推送（Splunk HEC，配置项 `util/config_audit.go` 里已定义），复用现有配置校验；
  - 权限：已有 `canReadAuditLog`（`CanReadGlobalAudit`），导出沿用。
- **验收**：管理员在审计日志页按时间/类型/操作人筛选生效；导出文件行数与筛选结果一致；无权限用户 403；新增单测覆盖过滤参数与导出格式。

### 3.2 自定义角色 / 全局角色

- **现状**：`pro/api/roles.go` 全部返回 404 或空数组；`global_role.go` / `role_mapping.go` 是空仓储；`api/router.go` 已注册这些控制器；`Roles.vue`、`RoleMappings.vue` 已按真实接口调用。
- **实现**：
  - 仓储层：按 `db.RoleRepository` / `GlobalRoleRepository` / `RoleMappingRepository` 接口实现 SQL 查询（表已存在：`role`、`global_role`、`user__global_role`、`group_role_mapping` 等）；
  - API 层：角色 CRUD、项目内角色分配、全局角色 CRUD 与分配、角色映射（LDAP 组 → 角色）；
  - 权限检查：复用 `api/projects/pro_features.go` 的 `proFeatureGate`，按 `CustomRolesManagement` / `GlobalRolesManagement` 放行；启用后逐项核对现有内置角色不可被删除/降权；
  - 与认证联动：`role_sync_svc.go` 在登录/LDAP 同步时把映射写入角色分配。
- **验收**：新建自定义角色并能分配给成员；成员权限即时生效；内置角色保护；全局角色与项目角色的组合权限测试通过；权限回归测试（已有 `*_perms*` 测试可参考）。

### 3.3 Task 摘要

- **现状**：`AnsibleStageView.vue` 在 `features.task_summary` 为真时展示摘要区；后端 `TaskOutputsCollector` 接口被占位。
- **实现**：
  - 实现 `TaskOutputsCollector`：任务启动时在项目临时目录创建输出文件，通过 `SEMAPHORE_OUTPUTS_FILE` 环境变量告诉任务进程；补充 ansible 回调插件收集 `set_stats` 的输出写入该文件（可用一个只读的 callback 插件实现，放 overlay 的 ansible plugins 目录，并在任务环境变量里加入 callback 路径）；
  - 任务结束时读取、校验、落库，供下游节点与摘要页读取；
  - 摘要内容：任务状态、耗时、失败步骤/报错首行、变更数量统计，可由任务输出文件或日志解析生成。
- **验收**：任务完成后摘要页展示正确数据；任务无输出时优雅显示空态。

### 3.4 Terraform Backend

- **现状**：`pro/api/terraform.go`、`terraform_inventory.go` 返回 404；表 `project__terraform_inventory_alias/state` 已存在。
- **实现**：按 `pro_interfaces/terraform_inventory_ctl.go` 定义实现仓储与接口：为 Terraform/OpenTofu 任务生成/管理 backend 配置（别名、状态存储位置），任务执行时写入工作目录；前端页面已存在，按调用契约对齐即可。
- **验收**：模板里配置 backend 别名后，任务生成的 `backend.tf` 正确；不配置时行为与现状一致。

### 3.5 项目级 Runner

- **现状**：全局 Runner 完整可用（`api/runners/`、Runner 页面）；`pro/api/projects/runners.go` 占位，`project_runners` 开关关闭。
- **实现**：为 Runner 增加项目归属维度（`runner` 表已有/需确认 project 字段，若无则新增迁移），实现项目内 Runner 的增删查与任务绑定校验：任务模板指定的 Runner 只能来自项目或全局可用集合；权限跟随项目角色。
- **验收**：项目 A 的 Runner 只能被 A 的任务使用；全局 Runner 行为不变；越权访问 403/404。

### 3.6 Secret Storage

- **现状**：`api/projects/secret_storages.go` 已有部分接口；真正读写外部密钥库的服务是空实现，四个后端占位（Vault、AWS Secrets Manager、Azure Key Vault、DVLS）。
- **实现**：
  - 定义统一接口（已有 `pro_interfaces` 骨架），先实现 **Vault KV v2**（最常用），按需加 AWS SM / Azure KV / DVLS；
  - 访问密钥保存时写入外部存储，任务执行时按需取回注入；本地只存引用；
  - 同步任务（`project__secret_sync` 表）：按模板/环境把密钥同步到目标；
  - 安全：外部连接凭据来自环境变量或 `_FILE`，日志脱敏，所有读写写审计事件。
- **验收**：配置 Vault 后可创建 Secret Storage，密钥存取正常，任务能引用密钥，日志不泄露明文。

### 3.7 Docker 执行器

- **现状**：`pro/services/tasks/docker/config.go` 占位；开源版只有本地执行器（直接在服务器进程里跑 ansible/tofu）。
- **实现要点**：
  - 新增 `DockerExecutor`，实现与本地执行器相同的任务接口（准备仓库、注入变量、执行、日志流、退出码、清理）；
  - 容器内挂载：仓库工作目录、项目临时目录、SSH 密钥临时文件、CA 证书等，只读挂载敏感项；
  - 镜像选择：模板可配置镜像（`dockerImage` 字段已在任务模板 UI 出现），默认用 `iflyelf/autosys` 运行镜像；
  - 日志与超时：attach 容器 stdout/stderr 实时转发到任务日志，支持 kill；
  - 权限：需要能访问 `/var/run/docker.sock`，需在文档中说明风险（等价 root）。
- **验收**：模板配置 Docker 执行器后任务在容器内完成，日志实时可见，取消任务能杀掉容器；默认本地执行不受影响。

### 3.8 K8s 执行器

- **现状**：`pro/services/tasks/k8s/config.go` 占位。
- **实现要点**：用 Kubernetes Job 执行任务，ConfigMap/Secret 传递变量与密钥，挂载 PVC 作为工作目录，watch Pod 状态与日志；依赖目标集群 kubeconfig（配置项已有 `SEMAPHORE_RUNNER_K8S_NAMESPACE` 等）。
- **验收**：集群内 Job 完成/失败/取消状态正确映射；日志实时输出。

### 3.9 Workflows（工作量最大）

- **现状**：DB 模型（`project__workflow_template/node/edge/run/approval`）和前端完整；后端仓储、服务、接口全是占位。
- **设计概要**：
  - **数据模型**：Workflow = 节点（引用任务模板）+ 边（成功/失败/条件分支）+ 变量；Run = 一次执行的实例，记录每个节点状态、输出、开始结束时间；
  - **编排引擎**：调度循环（可用任务池的定时轮询或事件驱动），按拓扑序推进就绪节点；节点完成事件回来触发后继节点；支持并发上限、失败重试、人工审批节点（`project__workflow_approval` 表已存在）；
  - **变量与输出**：依赖 TaskOutputs（见 3.3）在节点间传递输出；支持全局变量与表达式引用（前端编辑器已定义语法，按前端契约实现）；
  - **API**：`pro/api/projects/workflows.go` 的占位接口全部实现（列表、创建、编辑、校验、运行、取消、运行记录、统计）；
  - **幂等与恢复**：服务重启后能恢复未完成的 Run（从 DB 状态继续），节点级别幂等；
  - **权限**：工作流运行权限沿用项目角色，节点引用模板时校验权限与存在性。
- **分步落地**：先做"线性顺序执行 + 成功分支"最小可用版 → 条件分支 → 重试/审批 → 统计与历史；每一步都可独立发布。
- **验收**：三节点串联工作流能正确按序执行并把上一节点输出传给下一节点；失败分支生效；重启服务后运行中的 Run 能继续；取消能停止后续节点。

### 3.10 HA（最后考虑）

- **现状**：已完成并开启 `HighAvailability` 功能开关。`ha.enabled=true` 且 `ha.engine=redis|redis_sentinel` 时由共享 Redis 协调多节点；未启用时所有工厂返回 nil，保持单机内存语义。
- **实现**：`pro/pkg/haredis` 自研最小 RESP2 客户端（连接池、TLS、AUTH/SELECT、Sentinel 主库发现与失败重试、Pub/Sub 断线重订阅，不改 go.mod）；`pro/services/ha` 实现节点心跳与 TTL（`ha:node:<id>`）、掉线节点任务回收（孤儿清理）、集群面板（节点 + Redis INFO/keyspace 分组）、工作流运行/启动分布式锁、审计导出目标租约+续期+`Lost`、计划执行去重锁、WebSocket 跨节点广播、Runner 缓存版本号跨节点失效；`pro/services/tasks` 实现完整 Redis `TaskStateStore`（共享队列/运行中/活跃项目/别名/claim/finalize/运行时字段/停止广播，并保留本地 TaskRunner 指针以正确 kill/对账）及内存版回退。
- **验证**：`tests/profeatures` 使用内置假 RESP 服务（覆盖 TTL、Pub/Sub、Sentinel 故障转移）跑全部组件单测；用真实 Redis 7 容器验证命令、Pub/Sub、锁/租约与任务状态；`go build ./... && go test ./...` 通过。
- **已知限制**：完整审计导出 worker 仍是上游占位（本次只提供租约实现）；不支持 Redis Cluster；真实 Sentinel 故障转移靠本地/Docker 手工验证，CI 仅用假服务测试；HA 下定时任务刷新线程每 60s 重载 DB。

## 4. 分期路线图

| 阶段 | 内容 | 预计周期 | 产出/验收 |
|------|------|---------|----------|
| 0 | overlay 基建、`apply-overlay.js`、功能开关机制、CI 增加 Go 单测任务 | 2~3 天 | 空 overlay 构建成功；开关可配置关闭 |
| 1 | 审计日志过滤/导出 → Task 摘要 → 自定义角色/全局角色 | 2~3 周 | 三个功能上线，权限与导出测试通过 |
| 2 | Terraform Backend → 项目级 Runner → Vault Secret Storage | 2~3 周 | 生产常用能力补齐 |
| 3 | Docker 执行器 → 其余 Secret 后端 | 2~4 周 | 隔离执行可选启用 |
| 4 | Workflows（最小可用 → 完整） | 5~8 周 | 工作流端到端可用 |
| 5（可选） | K8s 执行器（HA 已完成） | 按需 | 视部署规模决定 |

每个阶段结束打一个 tag（如 `enhance-v1`），与上游版本解耦，随时可以只打上游补丁回退。

## 5. 测试与质量

- **单元测试**：每个实现的包补 `*_test.go`，沿用上游的表驱动风格；
- **集成测试**：复用上游 `api/*_test.go` 的 httptest 框架，对新增接口做鉴权矩阵测试（管理员/普通成员/无关用户/无权限角色）；
- **权限回归**：角色相关改动后跑全量 `api/...` 权限测试，确认内置角色行为不变；
- **冒烟测试**：`scripts/smoke-test.sh` 增加：`/api/system/info` 的 `features` 字段断言、审计导出下载、角色 CRUD 的最简流程；
- **CI**：新增 `go-test.yml` 工作流，对改动包跑 `go test`；镜像构建后继续跑现有冒烟测试；
- **安全**：涉及密钥的接口一律禁止日志输出明文；导出接口限制 `Sec-Fetch-Site`（已有中间件）。

## 6. 风险与维护

1. **上游升级冲突**：overlay 覆盖的是上游占位文件，上游一旦在这些文件里补充真实代码或改签名，需要人工合并；缓解办法是 CI 每次构建先应用 overlay 并编译，冲突在构建期暴露。
2. **数据库迁移冲突**：尽量零迁移；必须新增时使用独立版本号并在文档登记，上游出现相同版本号时手工重排。
3. **鉴权面扩大**：自定义角色会触及所有权限判断，必须按 5 的权限矩阵回归。
4. **体量增长**：功能多了以后，overlay 模式不如直接维护 fork 分支方便。建议在阶段 2 结束前评估一次：如果 overlay 超过约 20 个文件或需要修改上游核心文件超过 5 处，就把仓库切成"上游 merge 进 autosys 分支"的 fork 模式（仍可自动跟随上游，只是合并变成 git merge 而非补丁命中）。
5. **合规**：全程独立实现，不引入 PRO 私有代码或二进制；保留 MIT 版权声明。

## 7. 需要确认的决策点

1. **优先级**：是否按阶段 1→2→3→4 顺序推进？还是先集中做 Workflows？
2. **部署形态**：是否多副本部署（决定 HA 是否值得做）；
3. **Secret 后端**：实际用到哪个（Vault / AWS SM / Azure / DVLS），避免做无用后端；
4. **维护模式**：接受 overlay 方式（推荐先试），还是直接切 fork 分支；
5. **首个落地功能**：建议从「审计日志过滤/导出」开始，改动小、能完整验证 overlay + 开关 + CI 链路。

## 8. 建议的第一周动作

1. 搭 `overlay/` 与 `apply-overlay.js`，CI 加 `go test` 任务；
2. 把 `GetFeatures` 换成可开关的实现，先只打开 `audit_log_filters`；
3. 实现审计日志过滤与导出接口 + 单测；
4. 镜像构建、冒烟测试扩展、上线验证；
5. 再按反馈决定下一个功能。
