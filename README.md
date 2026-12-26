# autosys

autosys（自动化平台）是 [Semaphore UI](https://github.com/semaphoreui/semaphore) 的中文定制版 Docker 镜像，
提供 Ansible / Terraform / OpenTofu / Terragrunt / Shell 任务的 Web 管理界面。

- 上游项目：<https://github.com/semaphoreui/semaphore>
- 本仓库：<https://github.com/iflyelf/autosys>
- 镜像地址：
  - Docker Hub：`iflyelf/autosys`
  - 华为云 SWR（国内推荐）：`swr.cn-east-3.myhuaweicloud.com/iflyelf/autosys`
- 镜像 tag：`latest` 与上游版本号（如 `2.20.23`）
- 支持架构：`linux/amd64`、`linux/arm64`

## 与上游的差异

> 开源版里被 PRO 开关屏蔽的功能（工作流、自定义角色、审计过滤导出等）由 autosys 自行实现，
> 全部功能默认开放。设计、实施进度与模块清单见 [`docs/pro-features-plan.md`](./docs/pro-features-plan.md)。

| 项目 | 上游 Semaphore | autosys |
|------|---------------|---------|
| 界面语言 | 17 种语言 | 只保留简体中文。上游 zh_cn 缺失的 600 多条词条已补译，上游新增但尚未翻译的词条回退显示英文 |
| 品牌 | Semaphore UI | 自动化平台 |
| 命令名 | `semaphore` | `autosys`（如 `autosys user add`、`autosys runner start`） |
| 默认路径 | `/etc/semaphore`、`/var/lib/semaphore`、`/tmp/semaphore` | `/etc/autosys`、`/var/lib/autosys`、`/tmp/autosys` |
| 默认时区 | `UTC` | `Asia/Shanghai` |
| 运行用户 | `semaphore`（uid 1001） | `root` |
| 基础镜像 | Alpine | `iflyelf/ubuntu:lite`（Ubuntu） |
| 增强功能 | PRO 授权后可用 | 自研实现，默认全部开启（`AUTOSYS_FEATURES_DISABLED` 可逐项关闭） |

配置用的环境变量名与上游一致（`SEMAPHORE_*`），上游文档中的配置项可以直接使用。

### 定制方式

旧版直接用整份文件覆盖上游源码，上游每次升级都要手工合并。现在改为在构建时应用 overlay 与补丁：

1. 拉取上游指定版本源码；
2. [`scripts/apply-overlay.js`](./scripts/apply-overlay.js) 把 [`overlay/`](./overlay) 里的自研实现文件
   覆盖到上游占位文件上（新增功能全部在这个目录里，见 `docs/pro-features-plan.md`）；
3. [`scripts/apply-patches.js`](./scripts/apply-patches.js) 删除其他语言，并修改品牌、命令名、默认路径和时区。
   每处替换都必须命中，上游代码有变动时构建直接失败，不会漏改；
4. [`scripts/merge-i18n.js`](./scripts/merge-i18n.js) 按 `en.js` 的 key 合并上游 `zh_cn.js`
   和 [`i18n/zh_cn.json`](./i18n/zh_cn.json) 中的补译，生成最终的 `zh_cn.js`。

上游新增词条后，构建日志会打印 `WARN: N 条上游新增词条暂无中文`。把这些 key 的中文写进 `i18n/zh_cn.json` 即可。

Go 单元测试由 [`.github/workflows/go-test.yml`](./.github/workflows/go-test.yml) 运行：拉取当前上游版本、
应用 overlay 后执行 `go test ./...`，确保自研实现不破坏上游原有行为。

## 特性

- **分阶段构建**
  - 构建阶段：`iflyelf/ubuntu:latest`，已预装 Go、Node、Python 和完整工具链
  - 运行阶段：`iflyelf/ubuntu:lite`，只拷贝编译产物，再补齐运行依赖
  - 前端与架构无关，Go 用 `CGO_ENABLED=0` 交叉编译，多架构构建时不用 QEMU 跑编译器
- 运行阶段内置：
  - Ansible（独立 venv：`/opt/autosys/apps/ansible/venv`），附带 `boto3`、`pywinrm`、`paramiko`、`jmespath`、`netaddr` 等常用库
  - OpenTofu、Terraform、Terragrunt
  - `openssh-client`、`sshpass`、`rsync`、`git`、MySQL 和 PostgreSQL 客户端
- 自定义 [`ansible.cfg`](./conf/ansible/ansible.cfg)：YAML 输出、禁用 SSH 连接复用（规避 `ControlPersist` SIGPIPE 竞争）、pipelining
- `tini` 作为 PID 1，回收 ansible 产生的僵尸进程
- 内置 `HEALTHCHECK`，探测 `/api/ping`
- 自动跟随上游最新正式版，每天定时检查

## 快速开始

### Docker Compose（推荐）

仓库提供三份 compose 文件，按需要的数据库选一份：

| 文件 | 数据库 | 说明 |
|------|--------|------|
| [`docker-compose.yml`](./docker-compose.yml) | SQLite | 最简，单文件数据库，适合小规模 |
| [`docker-compose-mysql.yml`](./docker-compose-mysql.yml) | MySQL 8.4（Percona） | 沿用 [mysql-docker](https://github.com/iflyelf/mysql-docker) 镜像与调优，适合生产 |
| [`docker-compose-postgres.yml`](./docker-compose-postgres.yml) | PostgreSQL | 沿用 [postgres-docker](https://github.com/iflyelf/postgres-docker) 镜像与调优，适合生产 |

三份文件的数据库密码默认都是 `ysyh!9Sky`，管理员密码也是 `ysyh!9Sky`。
**生产环境请先 `cp .env.example .env` 并修改密码**，然后启动：

```bash
# SQLite
docker compose up -d

# MySQL
docker compose -f docker-compose-mysql.yml up -d

# PostgreSQL
docker compose -f docker-compose-postgres.yml up -d

docker logs -f autosys
```

浏览器打开 `http://<宿主机IP>:3000`，用 `.env` 里的 `SEMAPHORE_ADMIN` / `SEMAPHORE_ADMIN_PASSWORD` 登录。

两份数据库 compose 的约定：

- 数据库端口默认**不映射**到宿主机，只有 autosys 容器内互访；需要外部连接时取消 compose 里的 `ports` 注释。
- 网络为 autosys 专用（桥名 `autosys_net` / `autosys_pg_net`），固定 IPv4 + IPv6，
  网段避让 mysql-docker（172.21.4/5）、postgres-docker（172.22.0/1）、php-docker（172.21.0）。
- autosys 等数据库 `healthcheck` 通过后才启动。
- MySQL 会挂载 [`conf/mysql/conf.d/zz-autosys.cnf`](./conf/mysql/conf.d/zz-autosys.cnf)：
  `iflyelf/mysql` 镜像为 MGR 组复制默认开启了 `sql_require_primary_key`，
  而 Semaphore 有部分历史表没有主键，不关掉会报 `Error 3750`，迁移直接失败。

### docker run

```bash
docker run -d --name autosys --restart always \
  -p 3000:3000 \
  -e SEMAPHORE_DB_DIALECT=sqlite \
  -e SEMAPHORE_ADMIN=admin \
  -e SEMAPHORE_ADMIN_PASSWORD=change-me \
  -e SEMAPHORE_ADMIN_NAME=管理员 \
  -e SEMAPHORE_ADMIN_EMAIL=admin@localhost \
  -v "$PWD/config:/etc/autosys" \
  -v "$PWD/data:/var/lib/autosys" \
  swr.cn-east-3.myhuaweicloud.com/iflyelf/autosys:latest
```

使用 MySQL 或 PostgreSQL 时，把 `SEMAPHORE_DB_DIALECT` 设为 `mysql` / `postgres`，
并设置 `SEMAPHORE_DB_HOST`、`SEMAPHORE_DB_USER`、`SEMAPHORE_DB_PASS`、`SEMAPHORE_DB`。
启动脚本会先用 `nc -z` 等待数据库端口可用。

## 端口

| 端口 | 说明 |
|------|------|
| `3000` | Web 界面与 API |

## 数据卷

| 路径 | 说明 |
|------|------|
| `/etc/autosys` | `config.json`（首次启动自动生成）、`requirements.txt` |
| `/var/lib/autosys` | SQLite 数据库 `database.sqlite` |

## 环境变量

常用变量如下，完整列表见 [上游配置文档](https://docs.semaphoreui.com/administration-guide/configuration/)。

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `SEMAPHORE_DB_DIALECT` | `mysql` | `sqlite` / `mysql` / `postgres` |
| `SEMAPHORE_DB_HOST` | sqlite 时为 `/var/lib/autosys/database.sqlite` | 数据库地址，可带端口 |
| `SEMAPHORE_DB_USER` / `SEMAPHORE_DB_PASS` | - | 数据库账号（支持 `_FILE` 后缀读取文件） |
| `SEMAPHORE_DB` | `autosys` | 数据库名 |
| `SEMAPHORE_ADMIN` / `SEMAPHORE_ADMIN_PASSWORD` | - | 首次启动创建的管理员 |
| `SEMAPHORE_ADMIN_NAME` / `SEMAPHORE_ADMIN_EMAIL` | - | 管理员名称与邮箱 |
| `SEMAPHORE_ACCESS_KEY_ENCRYPTION` | - | 密钥存储加密 key（`head -c32 /dev/urandom \| base64`） |
| `SEMAPHORE_SCHEDULE_TIMEZONE` | `Asia/Shanghai` | 计划任务时区 |
| `SEMAPHORE_CONFIG_PATH` | `/etc/autosys` | 配置目录 |
| `SEMAPHORE_TMP_PATH` | `/tmp/autosys` | 项目临时目录 |
| `SEMAPHORE_IMPORT_PROJECT_FILE` | - | 首次启动时导入的项目备份文件 |
| `TZ` | `Asia/Shanghai` | 容器时区 |

额外的 Python 依赖写进 `/etc/autosys/requirements.txt`，容器启动时会安装到 ansible venv。

## 常见问题

### 任务偶发失败：`module_stdout`/`module_stderr` 为空，`rc: -13`

```
fatal: [10.0.51.22]: FAILED! => {"changed": false, "module_stderr": "", "module_stdout": "", "msg": "Module result deserialization failed: No start of json char found", "rc": -13}
```

原因：控制端（本容器或 Runner 容器）OpenSSH < 9.1 在 SSH 连接复用（`ControlMaster`/`ControlPersist`）空闲超时与新连接并发时触发 SIGPIPE 的已知问题，见 [ansible#81777](https://github.com/ansible/ansible/issues/81777)。与具体任务命令无关，会随机出现在 `modprobe`、`shell`、Gathering Facts 等任意任务，失败任务重试通常即可成功。

镜像内 `/etc/ansible/ansible.cfg` 已默认配置 `ssh_args = -o ControlMaster=no ...` 禁用连接复用；如果仍出现：

1. 更新 autosys 到包含该配置的镜像版本，并确认容器内配置生效：
   ```bash
   docker exec autosys grep -nE 'ssh_args|ControlMaster' /etc/ansible/ansible.cfg
   ```
   执行 `-vvv` 任务时，SSH 命令应包含 `-o ControlMaster=no` 且不再出现 `ControlPath/ControlPersist`。
2. 任务使用 **Runner** 时，Runner 容器也需使用新版镜像；项目 Git 仓库自带的 `ansible.cfg` 会覆盖镜像配置，需同步改为 `ssh_args = -o ControlMaster=no -o ServerAliveInterval=3 -o ServerAliveCountMax=5`。
3. 也可以在控制端升级 OpenSSH 到 >= 9.1 从根因解决。

### 任务报 `The module interpreter '/usr/bin/python' was not found`

```
/bin/sh: 1: /usr/bin/python: not found
fatal: [10.1.230.29]: FAILED! => {"msg": "The module interpreter '/usr/bin/python' was not found.", "rc": 127}
```

原因：`interpreter_python = /usr/bin/python` 会作用到**所有被管主机**。Ubuntu 22.04+、Debian 12+、RHEL 9+
默认只有 `python3`，没有 `/usr/bin/python` 这个路径，于是 setup 模块直接起不来。

镜像已默认使用 `interpreter_python = auto_silent`（自动探测 python3.13/3.12/…/python3，且不告警）。
如果仍报错，按下面顺序排查：

1. 确认没有被旧配置覆盖（`/etc/ansible/ansible.cfg` 里不应出现 `/usr/bin/python`）：

   ```bash
   docker exec autosys ansible-config dump --only-changed | grep -i INTERPRETER
   docker exec autosys grep -n interpreter_python /etc/ansible/ansible.cfg
   ```

   有覆盖就删除该行，或改成 `auto_silent`，然后 `docker restart autosys`。

2. 如果 `ansible-config dump` 已显示 `auto_silent`、任务仍报 `/usr/bin/python`，
   说明该值来自**优先级更高的变量**（变量 > ansible.cfg）。在容器里一次性排查：

   ```bash
   docker exec -it autosys sh -lc '
     echo "== 配置文件来源"; ansible-config dump --only-changed | grep -iE "CONFIG_FILE|INTERPRETER"
     echo "== 项目仓库自带的 ansible.cfg (会覆盖 /etc/ansible/ansible.cfg)"; find /tmp/autosys -name ansible.cfg 2>/dev/null
     echo "== 仓库/库存里写死的解释器"; grep -rn "ansible_python_interpreter" /tmp/autosys 2>/dev/null | head -20
     echo "== 容器环境变量"; env | grep -i ANSIBLE
     echo "== 用户级配置"; grep -n interpreter /root/.ansible.cfg 2>/dev/null
   '
   ```

   常见来源按概率排序：

   - 库存（Inventory）里给主机/组写了 `ansible_python_interpreter: /usr/bin/python`
   - 平台「变量组（Environment）」或任务模板的额外变量里写了
   - 项目 Git 仓库自带 `ansible.cfg`，任务运行目录就在该仓库下，会覆盖 `/etc/ansible/ansible.cfg`
   - 任务模板选了 **Runner**：此时任务在 runner 容器里执行，autosys 镜像的 `ansible.cfg` 不生效

   > 想确认某次任务用的是哪个配置文件，把任务模板的日志级别临时调到 `-vvv`，
   > 日志里会出现 `Using /path/to/ansible.cfg as config file`。

3. 不想逐个排查时，在平台的「变量组（Environment）」里加一条即可压过库存变量（额外变量优先级最高），立即生效：

   ```yaml
   ansible_python_interpreter: auto_silent   # 自动探测
   # 或明确指定
   ansible_python_interpreter: /usr/bin/python3
   ```

4. 混合环境（例如还有 CentOS 7 这类只有 `python2` 的机器），建议按主机设置，不要全局写死：

   ```yaml
   # 库存 YAML 示例
   all:
     hosts:
       deb12:   { ansible_host: 10.1.230.28, ansible_python_interpreter: /usr/bin/python3 }
       centos7: { ansible_host: 10.1.230.29, ansible_python_interpreter: /usr/bin/python }
   ```

也可以在目标机安装 `python-is-python3`（Ubuntu/Debian）补上 `/usr/bin/python`，
但更推荐上面按主机指定解释器的方式。

> **实测有效**：库存、变量组、镜像配置都查不出问题、任务却始终用 `/usr/bin/python` 时，
> 在「变量组（Environment）」加 `ansible_python_interpreter: auto_silent` 并把变量组挂到该模板，
> 重跑即可恢复。原因是额外变量优先级最高，能压过仓库里的 `ansible.cfg` 和 playbook 变量。
>
> 注意任务执行时的配置查找顺序：`仓库目录/ansible.cfg` → `$HOME/.ansible.cfg` → `/etc/ansible/ansible.cfg`。
> 容器里 `ansible-config dump` 显示正常，并不代表任务用的就是那份配置——仓库（尤其是「本地(local)」
> 类型的仓库，任务直接在该目录里运行）自带的 `ansible.cfg` 会整份覆盖镜像配置。

## 常用命令

```bash
# 查看用户 / 修改密码 / 新增管理员
docker exec -it autosys autosys user list --config /etc/autosys/config.json
docker exec -it autosys autosys user change-by-login --login admin --password 新密码 --config /etc/autosys/config.json
docker exec -it autosys autosys user add --admin --login ops --name 运维 --email ops@example.com --password 密码 --config /etc/autosys/config.json

# 版本信息
docker exec autosys autosys version
docker exec autosys ansible --version
```

## 本地构建

```bash
# 默认版本见 Dockerfile 中的 SEMAPHORE_REF
docker buildx build -t autosys:local .

# 构建指定上游版本（branch / tag / commit 均可）
docker buildx build -t autosys:local \
  --build-arg SEMAPHORE_REF=v2.20.23 \
  --build-arg VERSION=v2.20.23 .

# 冒烟测试：SQLite 初始化、登录、中文界面、工具链
bash scripts/smoke-test.sh autosys:local
```

默认使用国内镜像（`goproxy.cn`、`registry.npmmirror.com`）。海外构建可以通过 `GOPROXY`、
`NPM_REGISTRY`、`PIP_INDEX_URL` 这几个 build-arg 改回官方源。

## 自动构建（GitHub Actions）

| 工作流 | 触发 | 作用 |
|--------|------|------|
| [`docker-publish.yml`](./.github/workflows/docker-publish.yml) | push（Dockerfile / scripts / i18n / conf）、手动、每天 05:00、Star | 解析上游最新正式 release 后构建镜像，推送到 Docker Hub 与华为云 SWR，冒烟测试通过后合并多架构清单 |
| [`update-version.yml`](./.github/workflows/update-version.yml) | 每天 04:00、手动 | 检查 semaphore、OpenTofu、Terraform、Terragrunt、Ansible 的最新稳定版，有更新就改写 Dockerfile 的 `ARG`、提交，并触发构建 |

两个工作流都配置了 `concurrency`，同一分支只保留最新一次运行。手动构建时可以在 `version` 输入框指定上游 Tag。

### 构建方式（不用 QEMU）

`amd64` 和 `arm64` 在两个**原生 runner** 上并行构建（`ubuntu-latest` 和 `ubuntu-24.04-arm`），
各自先推送 `latest-amd64`、`latest-arm64` 这类单架构标签，最后由 `merge` 作业用
`docker manifest` 合并成多架构清单。整个过程不需要 QEMU 模拟，构建时间从约 2 小时降到 10~20 分钟，
产出的仍是 Docker v2 manifest list，华为云 SWR 可以正常拉取。

### 所需 Secrets

| Secret | 说明 |
|--------|------|
| `DOCKER_USERNAME` / `DOCKER_PASSWORD` | Docker Hub 账号 |
| `SWR_USERNAME` / `SWR_PASSWORD` | 华为云 SWR 登录凭据（`cn-east-3@<AK>` / 登录密钥） |
| `SWR_AK` / `SWR_SK` | 可选，华为云 AK/SK，用于把 SWR 仓库设为公开 |

## 许可

上游 Semaphore UI 以 MIT 许可发布，本仓库同样使用 [MIT](./LICENSE)。
