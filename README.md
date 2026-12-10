# Rabbit（Cairn-Y）

![Rabbit banner](README/rabbit-banner.png)

Rabbit 是一个面向**已授权安全评估**的多 Agent 协作平台。它使用事实图记录目标、计划和执行结果，并把运行时收敛为简单的 **Decide / Execute** 循环。

项目目录和 Python CLI 保留 `cairn` 名称；产品界面使用 Rabbit。

> **仅可用于已经获得资产所有者明确书面授权的测试。** 使用前请阅读 [AUTHORIZED_SECURITY_SCOPE.md](AUTHORIZED_SECURITY_SCOPE.md) 和文末免责声明。

## 核心模型

```text
Origin Fact
  └─ Goal
      └─ Decide（串行）
          └─ Step
              └─ Execute（可并行）
                  └─ Fact
```

- **Server** 是唯一状态真相源，保存 Project、Goal、Step 和 Fact，并通过 FastAPI 向界面和 Dispatcher 提供协议。
- **Dispatcher** 读取事实图，按项目串行运行 Decide，并在并发限制内运行 Execute。
- **Decide** 根据当前事实、目标、开放 Step 和 Hint 创建或调整下一批 Step；它不直接执行外部操作。
- **Execute** 处理一个已领取的 Step，发布一个 Fact，然后由 Server 结束对应 Step。

Server 负责提交执行结果和结束 Step。当前 Worker 推理路径只加载 `decide.md` 和 `execute.md`，没有单独的收尾阶段。

## 架构

```mermaid
flowchart LR
    UI["Rabbit Web UI / React"] --> Server["Server / FastAPI"]
    Server --> DB[("SQLite")]
    Dispatcher --> Server
    Dispatcher --> Worker["Pi Worker"]
    Worker --> Dispatcher
```

## CLI

当前 CLI 只有两个运行命令：

```text
cairn serve [--host HOST] [--port PORT] [--db-path PATH]
cairn dispatch --config PATH [--once]
```

- `cairn serve` 启动 API 和已构建的 Web UI。首次使用空数据库路径时，Server 创建当前简化 schema。
- `cairn dispatch` 持续运行 Decide / Execute 调度循环。
- `cairn dispatch --once` 执行一次调度迭代后退出，适合配置检查和测试。

可用 `cairn --help` 或 `cairn <command> --help` 查看完整参数。

## 本地启动

需要 Python 3.12+。Web UI 的本地构建还需要 Node.js 和 npm；运行 Pi Worker 需要可用的 Pi CLI 和模型配置。

### 1. 安装并启动 Server

```bash
cd cairn
python -m venv .venv
. .venv/bin/activate
python -m pip install -e .

DB="$HOME/.local/share/rabbit/cairn.db"
cairn serve --host 127.0.0.1 --port 8000 --db-path "$DB"
```

Server 会为不存在的数据库创建父目录和当前 schema。默认地址是 `http://127.0.0.1:8000/`。

### 2. 构建前端（可选）

发布时必须一起部署同一次构建生成的 `index.html` 和 `assets/`：

```bash
cd cairn/frontend
npm ci
VITE_OUT_DIR="$(mktemp -d)" npm run build
```

`VITE_OUT_DIR` 是构建输出位置。若要由 Server 提供新构建，请在 Server 停止时把该目录的完整内容复制到 `cairn/src/cairn/server/static/`。

### 3. 启动 Dispatcher

复制并编辑与执行方式匹配的示例配置。不要把真实密钥提交到仓库。

```bash
# 在仓库根目录准备本地执行配置：
cp cairn/dispatch.local.example.yaml dispatch.local.yaml

# 在另一个终端，从 cairn/ 目录运行：
cairn dispatch --config ../dispatch.local.yaml
```

本地 Worker 模式可参考 `cairn/dispatch.local.example.yaml`；Windows 启动器使用 `cairn/dispatch.windows.example.yaml` 的同一配置形状。

## Docker

准备私有环境文件和 Dispatcher 配置：

```bash
cp .env.example .env
cp dispatch.yaml dispatch.local.yaml
# 编辑 .env 和 dispatch.local.yaml；不要提交密钥
```

只启动 Server 和界面：

```bash
docker compose build pentest-server
docker compose up -d --no-deps pentest-server
```

启动完整服务：

```bash
docker build --platform linux/amd64 -f container/Dockerfile.pi \
  -t rabbit-pentest-worker:pi-0.84.4-jdk .
docker compose build pentest-server
docker compose up -d
```

浏览器打开 `http://127.0.0.1:8000/`。数据库位于 `./datas/cairn/`。停止服务时使用：

```bash
docker compose down
```

不要把模型 API 密钥写入公开的 `dispatch.yaml`。

## Dispatcher 配置

配置的主要部分如下：

```yaml
server: http://127.0.0.1:8000
runtime:
  execution: local            # local 或 container
  max_workers: 1
  max_running_projects: 1
  max_project_workers: 1
  interval: 3
  prompt_group: default

tasks:
  decide:
    timeout: 300
    max_steps: 3
  execute:
    timeout: 600
```

- `runtime` 控制执行后端、轮询间隔和并发限制。
- `tasks.decide` 控制决策超时与单次最多创建的 Step 数。
- `tasks.execute` 控制单个 Step 的执行超时。
- `workers` 注册 Worker、支持的任务类型、优先级、并发和模型环境。
- `container` 与 `local` 分别配置两种执行后端。

同一项目一次只运行一个 Decide；Execute 可在全局和项目并发上限内并行。

## 日常操作

- **启动**：本地运行时先执行 `cairn serve ...`，再在另一个终端执行
  `cairn dispatch --config PATH`；Docker 部署执行 `docker compose up -d`。
- **停止服务**：本地进程分别使用 `Ctrl+C`；Docker 部署执行
  `docker compose down`。数据库、配置和已有结果不会因此删除。
- **停止或恢复项目**：在项目列表或项目详情中使用“停止”与“恢复”。停止后
  Dispatcher 会取消该项目正在运行的任务并释放 Step；恢复只会让后续调度重新开始，
  不会删除已有 Fact、Step 或 Goal。
- **配置 Worker**：编辑 Dispatcher 使用的 YAML 中的 `workers`，或使用 Web
  界面的 Worker 页面。Docker 和 Windows 启动器已把界面连接到实际配置文件；
  手动本地启动 Server 时，应先把 `CAIRN_REPORT_COMPOSER_CONFIG_PATH` 设为同一个
  Dispatcher YAML 的路径。界面会保留 `server`、`runtime` 和 `tasks`。修改后重启
  Dispatcher；Docker 部署可执行 `docker compose restart pentest-dispatcher`。
- **查看结果**：打开 `http://127.0.0.1:8000/`，在项目详情查看事实图、时间线与
  Campaign 摘要，在“漏洞报告”查看 Observation 列表，在“审计”查看执行记录。

## 开发与测试

后端：

```bash
cd cairn
uv sync --group dev
.venv/bin/python -m pytest -q tests/
```

前端：

```bash
cd cairn/frontend
npm ci
npm test
VITE_OUT_DIR="$(mktemp -d)" npm run build
```

## 目录结构

```text
.
├── cairn/
│   ├── frontend/                    # React Web UI
│   ├── src/cairn/dispatcher/        # Decide / Execute 调度与 Worker 适配
│   ├── src/cairn/server/            # FastAPI、SQLite 与事实图
│   └── tests/                       # Python 测试
├── container/                       # Worker 镜像
├── dispatch.yaml                    # Dispatcher 配置模板
├── docker-compose.yaml              # 服务定义
└── .env.example                     # 环境变量模板
```

更多实现入口见 [llm.txt](llm.txt)、[INSTALL.md](INSTALL.md) 和 [docs/specs/](docs/specs/)。

## 免责声明

本项目仅面向获得明确授权的安全测试、自有资产验证、教学研究与实验环境。

1. 使用者必须在测试任何目标前获得资产所有者或其合法授权方的书面授权。
2. 使用者有责任了解并遵守所在地法律法规，并对自己的操作承担责任。
3. 模型输出可能包含误报、漏报或不准确描述；任何输出在人工核验前不应作为最终结论。
4. 本项目按“现状”提供，不提供明示或默示担保。
5. 不得将本项目用于破坏性操作、拒绝服务、未授权持久化、横向扩散或其他有害活动。

## License

本项目遵循仓库中的 [AGPL-3.0 License](LICENSE)。
