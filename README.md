# Rabbit（Cairn-Y）

![Rabbit banner](README/rabbit-banner.png)

Rabbit 是一个面向授权安全评估的多 Agent 协作平台。它基于 [oritera/Cairn](https://github.com/oritera/Cairn) 的事实图思想演进，将自动化探索收敛成一条可验证、可追踪、可交付的执行闭环：**Server 保存唯一状态，Dispatcher 负责任务调度，Pi Worker 执行 Decide / Execute，结果写回 Fact，确认的问题以 Finding 作为唯一真相源。**

项目目录和 Python CLI 保留 `cairn` 名称以兼容原工程结构，产品界面使用 Rabbit。

> ⚠️ **Rabbit 仅用于已获得明确授权的安全测试、内部验证和研究环境。** 使用前请阅读文末[免责声明](#免责声明)；范围约束约定见 [AUTHORIZED_SECURITY_SCOPE.md](AUTHORIZED_SECURITY_SCOPE.md)。

## 产品预览

### 全局仪表盘

![Rabbit dashboard](README/rabbit-dashboard-2026.jpg)

### 事实图项目工作台

![Rabbit workspace](README/rabbit-workspace-2026.jpg)

### 漏洞报告与交付

![Rabbit vulnerability reports](README/rabbit-vulnerabilities-2026.jpg)

<details>
<summary>查看登录页面</summary>

![Rabbit login](README/rabbit-login-2026.jpg)

</details>

## Cairn-Y 核心模型

```text
Origin
  └─ Goal
      └─ Decide（串行决策，只创建/调整 Step）
          └─ Step
              └─ Execute（并行执行）
                  ├─ Fact
                  └─ Finding（可选，必须关联 Fact）
```

- **Server**：唯一状态真相源，维护 Project、Goal、Step、Fact 和 Finding。
- **Dispatcher**：负责项目生命周期、串行 Decide、并行 Execute、Worker 调度、租约、心跳和超时。
- **Pi Worker**：通用执行单元；当前运行配置只注册 Pi，不保留第二套执行内核。现有 Pi CLI 仍是运行 baseline。
- **Node Pi SDK boundary**：`cairn/pi-sdk` 已接入本地 Execute-only Python bridge。Pi SDK Execute 的本地 observation 捕获只接受固定的私有 task-input resource；它仍可读取冻结图和经过验证的 Project Artifact，但没有直接 URL-fetch 工具。需要直接访问网络的已授权探索必须使用现有 Pi CLI Execute 路径。Decide 与默认执行路径仍使用 Pi CLI；SDK 路径固定 Pi 1.6.0，支持内置模型和经过双重校验的 Commandcode OpenAI-compatible 配置。cleanup certainty 与 Windows Job Objects 尚未实现。
- **Fact**：执行阶段确认的客观结果；Step 无论成功、失败还是未发现问题，最终都收敛为 Fact。
- **Finding**：Execute 原生输出的结构化发现，是报告系统唯一允许使用的发现来源。
- **Vulnerability**：Finding 面向界面和导出格式的投影，不是第二套漏洞数据源。
- **报告 Agent**：只整理已有 Finding 的表达和证据，不从 Fact 猜测漏洞、不新增漏洞、不改变严重度。

## 架构

```mermaid
flowchart LR
    UI["Rabbit Web UI / React"] --> Server["Server / FastAPI"]
    Server --> DB[("SQLite")]
    Dispatcher["Dispatcher"] --> Server
    Dispatcher --> Worker["Pi CLI Worker / local Pi SDK Execute"]
    Worker --> Dispatcher
    Worker --> Scope["Project Context / Scope Guard"]
    Scope -. optional egress proxy .-> Target["Authorized Project Scope"]
    Server --> Report["Finding Projection & Report Agent"]
```

运行时只有三类任务：

1. `decide`：读取当前 FGS 状态，创建下一批 Step；同一项目始终串行。
2. `execute`：执行一个 Step，输出 Fact 描述和可选 Finding；允许并行。
3. `execute_conclude`：将结果原子写回 Server，结束 Step 并建立来源关系。

## v1.0 执行层增强

v1.0 将执行核心与 Cairn-Y 完全对齐，重点解决"长实验被切断、失败后从零重来"的收敛问题：

| 能力 | 说明 |
|---|---|
| **有界步骤提示词** | decide/execute/conclude 三段提示词内置边界约束：一步回答一个可验证的问题、确认即停、不为穷尽而穷尽，前置未确认不开工。 |
| **step_recovery 会话恢复** | 执行超时或解析失败后进入 `summary_pending` / `commit_pending` 状态机，重试时**不重新执行原动作**，只补摘要或重放提交；恢复失败升级为 `needs_attention` 并禁止自动重跑，等待人工检查。 |
| **严格输出解析与修复环** | fail-closed 的 JSON 解析（重复键、围栏、尾部残渣一律拒绝），失败后带语法诊断的定向修复重试，修复不通过才判定失败。 |
| **工具超时扩展** | Pi bash 工具单次调用默认 90 秒上限（`CAIRN_BASH_TIMEOUT_SECONDS` 可调），防止单条命令耗尽整步预算。 |
| **JDK 工具链** | Worker 镜像内置 JDK，`jdb` / `javap` 开箱即用，Java 调试协议（JDWP）类目标无需手写协议实现。 |
| **600 秒执行预算** | 每步 600s（探索 540s + 收尾预留 60s）+ 独立 90s 收尾预算，长利用链（协议交互、多阶段验证）可以一步完成。 |

同时，Hint（操作员提示）会随每个新阶段注入 Worker 上下文：提示可以是证据、建议、修正或明确约束，由 Agent 按内容解读，不覆盖更高优先级的指令。

## 当前能力

- **统一工作台**：仪表盘、项目、漏洞报告、Worker、模板、审计日志和系统设置集中管理。
- **事实图探索**：以 Goal / Step / Fact / Finding 构建可视化关系图，保留来源、时间线和执行日志。
- **单循环 Agent 架构**：Decide 串行决策，Execute 并行执行，conclude 原子回写，避免双状态源。
- **执行可靠性**：有界提示词、会话恢复、严格解析修复环与工具超时控制（见上文 v1.0 执行层增强）。
- **隔离 Worker**：容器化 Pi Worker、并发控制、租约、心跳、超时、启动健康检查和故障切换。
- **范围与出站约束**：项目上下文和 Scope Guard 约束目标边界；需要强制网络层控制时可启用出站代理。
- **Finding 驱动报告**：漏洞视图只投影已关联真实 Fact 的 Finding，不从普通执行日志猜测漏洞。
- **交付链路**：漏洞筛选、状态管理、证据截图、报告 Agent、导出记录以及 Markdown / PDF / DOCX 等格式导出。
- **客户模板**：导入并启用 DOCX 模板，将结构化发现和证据图片填充到客户报告。
- **运营与审计**：全局统计、风险趋势、通知、操作审计、数据保留策略和系统健康检查。
- **身份安全**：注册开关、算术验证码、失败次数限制、bcrypt 密码哈希和服务端 Session。

## Windows 로컬 MVP (Revision 2)

Windows에서 Docker 없이 Pi CLI Worker 하나로 `Decide`와 `Execute`를 실행하는 경로입니다. API 키는 설정 파일이나 명령줄에 저장하지 않습니다.

```powershell
.\tools\run-rabbit.ps1 -Setup
.\tools\run-rabbit.ps1
```

기본 제한은 프로젝트 하나, Worker slot 하나입니다. 프로젝트의 **중지**는 향후 예약을 차단하고 Rabbit이 시작한 Windows process tree를 종료합니다. DB, workspace, recovery 상태, Fact/Finding, 진단용 도구 실행 기록은 유지되며 중지된 프로젝트는 재시작 후 자동 재개되지 않습니다.

전체 절차와 실제 Windows 인수인계 점검표는 [Windows 로컬 MVP 실행](docs/windows-local-mvp.md)을 참조하세요. 현재 Windows 호스트와 실제 모델 제공자에서의 수동 acceptance는 아직 수행하지 않았습니다.

## 快速启动

### 先选运行方式

如果只需要打开工作台、检查报告或审查项目，**只启动 Server 即可**。以下两条路线从新的空数据库开始，不启动 Dispatcher 或 Worker，也不需要模型密钥。Server 自带报告后台和审查定时检查，并非只读查看器；查看已有证据时请使用受控副本，注意已配置的报告模型可能接收 Finding 材料（[Server 启动逻辑](cairn/src/cairn/server/app.py)、[报告后台](cairn/src/cairn/server/report_agent_service.py)）。

| 对比项 | Docker：仅 Server | 本地：仅 Server（macOS / Linux） |
|---|---|---|
| 先决条件 | Git、可用的 Docker Engine/Desktop、Compose v2；宿主机不必装 Python 或 Node | Git、Python 3.12+、Node.js 和 npm；建议使用 Node 22 系列的 22.12 或更高版本，不需要 Docker 或 Pi CLI |
| 前端 | 构建镜像时生成并复制到 Server | 在宿主机构建，再部署同一批 `index.html` 和 `assets/` |
| 浏览器地址 | `http://127.0.0.1:8000/` | `http://127.0.0.1:8765/`（下文显式指定；CLI 默认端口仍是 8000） |

两者使用相同的 SQLite schema、迁移命令和审查规则。版本与路径依据：[Dockerfile](Dockerfile)、[docker-compose.yaml](docker-compose.yaml)、[Python 包声明](cairn/pyproject.toml)、[前端锁文件中的 Node 要求](cairn/frontend/package-lock.json)、[CLI 参数](cairn/src/cairn/cli.py)。

在持久目录取得代码。以下 Server 步骤以 `ca3df71` 为基准；不要在有服务运行的检出目录内切换版本：

```bash
git clone https://github.com/Rabbit0007/Rabbit.git
cd Rabbit
git checkout ca3df71
```

### Docker：仅启动 Server 和界面

在**新副本的仓库根目录**准备 Compose 需要的文件，不要覆盖既有配置。模板和忽略规则见 [.env.example](.env.example)、[dispatch.yaml](dispatch.yaml)、[.gitignore](.gitignore)。

```bash
umask 077
cp .env.example .env
cp dispatch.yaml dispatch.local.yaml
chmod 600 .env dispatch.local.yaml
```

分别生成三个随机值（如每次运行 `openssl rand -hex 32`），填入 `.env` 中的三个服务令牌；不要放入模型密钥。`dispatch.local.yaml` 是 Compose 挂载的本机文件；空库预览保留模型占位符即可。按 [Compose 服务定义](docker-compose.yaml) 只构建和启动 `pentest-server`：

```bash
docker compose config -q
docker compose build pentest-server
docker compose run --rm --no-deps pentest-server uv run cairn migrate
docker compose up -d --no-deps pentest-server
docker compose ps pentest-server
```

打开 `http://127.0.0.1:8000/`，在允许注册时创建账号。数据库位于宿主机 `./datas/cairn/`。用 `docker compose logs pentest-server` 查看启动日志，用 `docker compose stop pentest-server` 停止此服务。配置、端口和挂载以 [docker-compose.yaml](docker-compose.yaml) 为准。

### 本地（非 Docker）：安装 Server 和界面

在仓库根目录进入 `cairn/` 再安装；根目录不是 Python 包。以下命令在同一终端执行，`python` 须为 3.12 或更高版本（[cairn/pyproject.toml](cairn/pyproject.toml)）：

```bash
cd cairn
python -m venv .venv
. .venv/bin/activate
python -m pip install -e .
```

**先构建，再部署。** 在 `cairn/` 执行下列命令，把 `VITE_OUT_DIR` 设为仓库外新建的临时目录。它是 Vite 的**构建**参数，不是 Server 的静态目录开关。若省略，构建会写入 `src/cairn/server/static/`，且不会清空旧产物。只验证构建时，不要执行最后的复制；实际运行时应在 Server 停止的部署副本中复制整套产物。不要提交生成的入口文件或资源包（[vite.config.js](cairn/frontend/vite.config.js)、[构建脚本](cairn/frontend/package.json)、[静态路由](cairn/src/cairn/server/app.py)、[部署顺序](docs/v14-release-procedure.md)）。

```bash
(
  set -e
  UI_BUILD="$(mktemp -d /tmp/rabbit-ui.XXXXXXXX)"
  (cd frontend && npm install && VITE_OUT_DIR="$UI_BUILD" npm run build)
  # 只验证构建时略过下一行
  cp -R "$UI_BUILD/." src/cairn/server/static/
)
```

为当前用户选定持久数据库路径，同一路径分别用于迁移和启动。`migrate` 会创建父目录并按顺序迁移；普通 `serve` 校验迁移记录，不自动更新 schema（[CLI](cairn/src/cairn/cli.py)、[数据库实现](cairn/src/cairn/server/db.py)）：

```bash
umask 077
DB="$HOME/.local/share/rabbit/cairn.db"
cairn migrate --db-path "$DB"
cairn serve --host 127.0.0.1 --port 8765 --db-path "$DB"
```

浏览器打开 `http://127.0.0.1:8765/`，用 `Ctrl-C` 停止前台 Server。空库可以查看登录页；不需要用 Worker 连接测试来验证安装。

**macOS 常驻部署：** 仓库未附可直接安装的 launchd `.plist`、macOS 启动脚本或 `runtime.env` 模板。[发布记录](docs/v14-release-acceptance-evidence.md)中的 `runtime.env` 是该主机的启动脚本读取的文件，不是 [`cairn serve`](cairn/src/cairn/cli.py) 自动读取的文件。已有 launchd 部署应核对 plist/启动脚本中的绝对路径：虚拟环境、运行副本、数据库和日志都应位于持久目录；不要把密钥写进 plist 或日志。升级前先卸载会自动重启的作业，再确认进程退出，见[发布与回滚流程](docs/v14-release-procedure.md)。

### 配置与端口对照

| 配置项 | 用途与边界 | 依据 |
|---|---|---|
| `CAIRN_INTERNAL_TOKEN` | 受信任服务向 Server 认证；不是浏览器密码，也不代替审查操作员会话 | [认证中间件](cairn/src/cairn/server/middleware/auth.py)、[审查路由](cairn/src/cairn/server/routers/project_review.py) |
| `CAIRN_DISPATCHER_INTERNAL_TOKEN`、`CAIRN_DISPATCHER_INTERNAL_URL` | Server 查询 Dispatcher 私有接口；与上行令牌分开。未启动 Dispatcher 时，Worker 状态不可用并不表示 Web 启动失败 | [Server 端代理](cairn/src/cairn/server/routers/workers.py)、[Dispatcher 私有接口](cairn/src/cairn/dispatcher/internal_api.py) |
| `CAIRN_WORKER_EGRESS_PROXY_TOKEN` | 出站代理专用令牌，不是模型密钥 | [.env.example](.env.example)、[代理入口](cairn/src/cairn/egress_proxy.py) |
| `CAIRN_DISPATCH_CONFIG` | Compose 选择挂载到 `/cairn/dispatch.yaml` 的宿主机文件，默认是仓库根目录的 `dispatch.local.yaml`；Server 侧只读 | [docker-compose.yaml](docker-compose.yaml) |
| `CAIRN_ALLOW_REGISTRATION`、`CAIRN_ENABLE_API_DOCS` | 分别控制注册和交互式 API 文档；Compose 在 `environment` 中显式设置为 `1` 和 `0` | [Compose](docker-compose.yaml)、[注册路由](cairn/src/cairn/server/routers/auth.py)、[FastAPI 入口](cairn/src/cairn/server/app.py) |

不要混用两个端口：`8765` 是上面的本地 Web 地址；Dispatcher 私有接口默认未启用，其默认监听地址是 `127.0.0.1:8989`，不是 `8766`。Compose 内部使用 `8989`，不将它发布到宿主机。只启动 Server 不需要预留第二个端口（[CLI](cairn/src/cairn/cli.py)、[私有接口默认值](cairn/src/cairn/dispatcher/internal_api.py)、[Compose](docker-compose.yaml)）。

审阅现有配置时，[dispatch.yaml](dispatch.yaml) 的 `server` 指向状态服务，`runtime` 规定运行方式和并发上限，`tasks` 分列 Decide / Execute，`container` / `local` 是两种运行环境，`workers` 是 Worker 清单。`common_env` 提供共享值，普通 CLI Worker 的 `env` 覆盖同名值；SDK 的部分字段另有来源校验（[配置类型与合并规则](cairn/src/cairn/dispatcher/config.py)）。Worker 卡片从 `PI_CLI_COMMAND_JSON` 指定的简单包装脚本读取模型名称时只作静态显示，不会执行脚本，也不能据此证明模型连接成功（[显示逻辑](cairn/src/cairn/dispatcher/pi_cli_display.py)）。

### 两种模式共用：纳入 V14 项目审查

**安装、迁移和新建项目都不等于纳入审查。** 登记只增加保护，不授予目标测试权限。对需要保护的项目，先在隔离副本演练，再按[离线登记流程](docs/v14-release-procedure.md)操作：

1. 阻止新调度，排空租约和执行，独立确认外部进程已退出；停止 Server、Dispatcher 及其他数据库写入进程。备份含已提交 WAL 的一致数据库。在整个登记过程中保持静止。
2. 由数据库文件的本地 POSIX 所有者核对数据库绝对路径（`DB`）、项目 ID（`PROJECT_ID`）、`created_at` 和当前 `projects.event_seq`（`CUT_EVENT_SEQ`）；记录静止时刻的 UTC 时间 `CUT_UTC`（`YYYY-MM-DDTHH:MM:SSZ`）。确认自该时刻起没有新 claim。不能用 Fact 数量或旧快照推算这些值。
3. 使用刚刚核实的值登记，保存提交后返回的 JSON。命令要求已迁移的数据库；忙写、未排空、序号不符或已有登记均应停止排查，而非改写历史（[命令参数](cairn/src/cairn/cli.py)、[所有权和事务校验](cairn/src/cairn/server/project_review_enrollment.py)）：

   ```bash
   cairn enroll-project-review --db-path "$DB" --project-id "$PROJECT_ID" \
     --coverage-start-event-seq "$CUT_EVENT_SEQ" --coverage-started-utc "$CUT_UTC" \
     --confirm-dispatch-quiescent
   ```

   Compose 用户保持常驻服务停止，在一次性 `pentest-server` 容器中执行同一命令（命令前缀为 `docker compose run --rm --no-deps pentest-server uv run`）；`--db-path` 要传容器内的实际路径，默认是 `/root/.local/share/cairn/cairn.db`。仍须核实执行账户就是文件所有者（[挂载定义](docker-compose.yaml)、[数据库默认路径](cairn/src/cairn/server/db.py)）。

4. 只启动 Server，以操作员会话读取 `GET /projects/{id}/review/v1`；核对项目与登记切点。初始记录为 `observed`、revision 0、零次新 claim；如果已出现 hold，请查看原因。对已存在但未登记的项目，该读请求返回 404（[审查路由](cairn/src/cairn/server/routers/project_review.py)、[登记与读回](docs/v14-release-procedure.md)）。

**何时暂停？** 登记后按项目累计，第 12 次新 claim 与 hold 一起提交，重复回执不重复计数。对尚未完成的顶层 Goal，从有效的已验证进展时间或登记切点起满 **4 小时**（含停机时间）也会触发 hold。两者同时到期时先按时间拒绝新 claim。计数不是完成的 Step 数，经过 4 小时也不证明目标无法完成（[计数与计时](cairn/src/cairn/server/project_review.py)、[准入检查](cairn/src/cairn/server/project_review_admission.py)）。

`held → under_review → closed` 是人工审查，不是重启流程。出现 `PROJECT_REVIEW_REQUIRED` 后，操作员核查 hold 原因、证据与清理状态；可开始审查、登记或撤销有证据的判据并记录处置。Worker 自述、心跳和新增 Fact 都不是独立验证。关闭审查不会清除 hold 或恢复执行；hold 或 Stop 也不证明外部进程已经退出。详见[审查协议与保留操作](docs/v14-p3-project-review-admission.md)。

### 升级、回滚与故障排查

1. **先停写，再备份。** 记录旧代码版本，停止全部写入者（含报告后台）。保存同一时点的数据库及 WAL、SHM（如存在），或使用 SQLite 备份 API；一并保留配置、项目上下文、journal、工作区和证据。Compose 的对应位置是 `./datas/cairn/`、`./datas/runtime/`、`./.rabbit/` 和 `rabbit-pentest-artifacts` 卷；不要用 `docker compose down -v`。本地部署以实际 `--db-path` 和持久目录为准（[Compose 挂载](docker-compose.yaml)、[安装与升级](INSTALL.md)）。
2. **先迁副本，不在启动时试错。** 用新版本在副本上运行 `cairn migrate --db-path`（传入副本路径），核对 `PRAGMA integrity_check`、`PRAGMA foreign_key_check`、主要记录数及证据哈希，并验证旧版本能恢复匹配备份。通过后才以同一版本、单一迁移进程对真实库执行上面的迁移命令。切换时同时部署对应版本的前端入口和资源；失败则停止新写入、隔离失败现场，整套恢复旧代码与备份，不做原地降级（[数据库迁移](cairn/src/cairn/server/db.py)、[发布与回滚流程](docs/v14-release-procedure.md)）。

| 现象 | 先检查什么 |
|---|---|
| 首页返回 200 但白屏、缺样式 | 用浏览器网络面板确认页面引用的 `/static/assets/` 下的 JS、CSS 也返回 200；缺哪一个都应重新部署**同一批**入口和资源，而不是只复制 HTML（[静态路由](cairn/src/cairn/server/app.py)、[前端发布检查](docs/v14-release-procedure.md)）。 |
| `serve` 提示缺库、pending migration 或 checksum 不符 | 核对绝对路径与代码版本；pending 按上述流程迁移，checksum 不符则保留现场并核对匹配备份，不要手改迁移表（[数据库校验](cairn/src/cairn/server/db.py)）。 |
| Web 无法连接或返回 401 | 先区分宿主机 8000 和本地示例 8765，检查 Server 日志与端口占用。未登录访问受保护接口得到 401 是正常现象；用浏览器会话验证，不要把内部令牌放入 URL（[Compose](docker-compose.yaml)、[认证中间件](cairn/src/cairn/server/middleware/auth.py)）。 |

### Docker 全栈：v1.0 发行示例

以下保留 v1.0 标签的启动方式；不要混用不同标签的镜像、配置和数据库。完整的首次安装、升级、备份和故障排查见 [安装与升级](INSTALL.md)。

需要 Docker Engine/Desktop、Compose v2，以及可用的 OpenAI-compatible 模型接口。

```bash
git clone https://github.com/Rabbit0007/Rabbit.git
cd Rabbit
git checkout v1.0
cp .env.example .env
cp dispatch.yaml dispatch.local.yaml
```

在 `.env` 填入三个服务令牌：

```dotenv
CAIRN_INTERNAL_TOKEN=replace-with-random-value
CAIRN_DISPATCHER_INTERNAL_TOKEN=replace-with-another-random-value
CAIRN_WORKER_EGRESS_PROXY_TOKEN=replace-with-another-random-value
```

在 `dispatch.local.yaml` 的 `PI_API_KEY` 填入模型密钥，保持该文件仅在本机；当前模板注册 4 个 GLM-5.3 Pi Worker，并使用：

```text
Model: glm-5.3
Base URL: https://open.bigmodel.cn/api/coding/paas/v4
Provider API: openai-completions
```

如需其他模型，只修改本机的 `dispatch.local.yaml`。该文件已被 Git 忽略，不要把真实密钥写入公开的 `dispatch.yaml` 模板。`TSEC_SERVER_HOST` 如与本机容器网络不符，也需在本地配置中调整。

构建 Worker 镜像（v1.0 起内置 JDK，提供 `jdb`/`javap`）并启动：

```bash
docker build --platform linux/amd64 -f container/Dockerfile.pi -t rabbit-pentest-worker:pi-0.84.4-jdk .
docker compose build pentest-server
docker compose run --rm pentest-server uv run cairn migrate
docker compose up -d
docker compose ps
```

打开 `http://127.0.0.1:8000/`，首次启动后在登录页注册账号。停止服务：

```bash
docker compose down
```

数据库保存在 `./datas/cairn/`，claim/recovery journal 保存在 `./datas/runtime/`，报告证据保存在 Docker volume `rabbit-pentest-artifacts`。服务默认只绑定 `127.0.0.1:8000`。前端在 Docker 构建过程中自动构建，无需预先执行 npm 命令。Compose 的默认 Server command 不执行 migration；首次安装和升级必须单独运行 `cairn migrate`。普通 `cairn serve` 只校验 schema version/checksum，不会自动修改数据库。

> 修改 `dispatch.local.yaml` 后需要 `docker compose up -d --force-recreate pentest-dispatcher` 才会生效：它是单文件 bind mount，普通 `restart` 不会重新加载。

## 默认 Worker 并发

仓库模板默认注册 4 个同模型 Pi Worker；调度并发上限为 4：

```text
glm-5.3-1 ... glm-5.3-4
```

默认调度约束：

```yaml
runtime:
  max_workers: 4
  max_running_projects: 1
  max_project_workers: 4

tasks:
  decide:
    max_steps: 3
  execute:
    timeout: 600                # 每步执行预算（v1.0 关键配置）
    conclude_timeout: 90
    conclude_reserve_seconds: 60
```

这样一次只运行一个项目，最多使用 4 个并发调度槽。Decide 始终串行，不会出现多个决策器同时修改 FGS。

## 报告生成

报告链路只有一条：

```text
Decide 创建 Step
→ Pi Execute 返回 description + optional finding
→ conclude 原子创建 Fact 并结束 Step
→ 合法 Finding 与 Fact 关联写入
→ Finding 投影为漏洞视图
→ 报告 Agent 整理已有 Finding
→ UI 展示或导出
```

进入漏洞报告的 Finding 必须满足：

- `kind` 为 `security_vulnerability` 或 `vulnerability`
- `severity` 为 `critical`、`high`、`medium` 或 `low`
- 关联真实 `fact_id`

只有 Fact、没有 Finding 的执行结果不会进入漏洞报告。

报告只使用已记录的 Finding 和关联证据，不从普通执行日志推断漏洞。

## 开发与测试

后端测试：

```bash
cd cairn
uv sync
uv run --with pytest --with httpx python -m pytest
```

前端测试与构建检查（不覆盖 Server 提供的资源，见 [package.json](cairn/frontend/package.json) 和 [Vite 配置](cairn/frontend/vite.config.js)）：

```bash
cd cairn/frontend
npm ci
npm test
VITE_OUT_DIR="$(mktemp -d)" npm run build
```

要在浏览器中检查本地界面，按[快速启动](#快速启动)将构建产物部署到运行副本，先迁移数据库，再启动 Server。独立的构建检查不会替换正在使用的前端。

`cairn serve --migrate` 仅用于操作者已完成备份检查的本地兼容流程。生产升级不要把 migration 隐藏在 Server 启动中。先停止所有 DB writer，按 [安装与升级](INSTALL.md) 在副本上验证 migration 与 restore，再对 live DB 单独运行 `cairn migrate`。

本地 CLI Worker 以宿主用户权限运行，并不在 sandbox 中。部署常驻服务时，DB、配置、runtime/recovery、workspace、private root 和日志必须放在 `/tmp` 之外的持久目录；密钥只通过受控环境或凭据存储注入，不得写入配置文件、plist 或日志。

常用检查：

```bash
docker compose ps
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8000/
```

## 目录结构

```text
.
├── cairn/
│   ├── frontend/                         # Web UI
│   ├── src/cairn/dispatcher/             # 调度、任务和 Pi Worker 适配
│   ├── src/cairn/server/                 # API、认证、状态、Finding 和报告
│   └── tests/                            # 后端与 Cairn-Y 核心测试
├── container/                            # Worker 容器（Dockerfile.pi 内置 JDK）
├── docs/specs/                           # 协议与调度设计
├── .rabbit/context/                      # 可复用项目上下文模板
├── dispatch.yaml                         # 默认 Pi Worker 配置（占位符模板）
├── docker-compose.yaml                   # 完整运行环境
└── .env.example                          # 环境变量模板
```

## 设计与验证文档

- [英文项目上下文（供 AI 助手阅读）](llm.txt)
- [版本变更记录](CHANGELOG.md)
- [Cairn-Y 实现总结](cairn/CAIRN_Y_SUMMARY.md)
- [测试报告](cairn/TEST_REPORT.md)
- [Server 协议](docs/specs/server-protocol.md)
- [Dispatcher 设计](docs/specs/dispatcher-design.md)

## 免责声明

**本项目仅面向获得明确授权的安全测试、自有资产验证、教学研究与实验环境。**

1. **授权前提**：使用者必须在使用本工具对任何目标进行测试之前，获得目标资产所有者（或其合法授权方）的书面授权。在未获授权的情况下对任何计算机信息系统进行渗透测试、漏洞探测或利用，在大多数司法辖区内属于违法行为。
2. **合规责任**：使用者有责任自行了解并遵守所在地的法律法规（包括但不限于《网络安全法》《数据安全法》《刑法》相关条款及所在国同类法律）。因使用或滥用本工具而产生的任何直接或间接法律责任，由使用者自行承担，与本项目作者及贡献者无关。
3. **输出不保证正确**：本工具的发现、结论和报告由大语言模型 Agent 生成，可能存在误报、漏报、过时或不准确的描述。任何 Finding 在被人工复核并验证之前，不应作为事实依据或交付结论使用。
4. **无担保**：本项目按"现状"（AS IS）提供，不提供任何明示或默示的担保，包括但不限于适销性、特定用途适用性和不侵权。详见 [LICENSE](LICENSE)（AGPL-3.0）第 15、16 条。
5. **禁止用途**：不得将本工具用于破坏性操作、拒绝服务、持久化控制未授权资产、横向扩散、供应链攻击或其他任何危害他人系统与数据的行为。
6. **后果自担**：下载、复制或使用本工具即视为已阅读、理解并同意本免责声明的全部条款。不同意请立即停止使用并删除本工具。

## 致谢

Rabbit/Cairn-Y 基于 [oritera/Cairn](https://github.com/oritera/Cairn) 的事实图协作思想继续演进。感谢原项目对 Fact 图谱、Agent 协作和自动化探索方向的开源贡献。

## License

本项目遵循仓库中的 [AGPL-3.0 License](LICENSE)。
