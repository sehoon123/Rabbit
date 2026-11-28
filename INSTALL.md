# Rabbit 安装与升级

## 环境要求

- Docker Engine/Desktop，Docker Compose v2（`docker compose version` 可用）
- Git、可访问 GitHub/GHCR 和模型服务的网络
- 可用的 GLM-5.3 或其他 OpenAI-compatible 模型密钥
- Docker 守护进程可用；Dispatcher 会挂载 Docker socket 来启动任务容器，请仅在受信任的主机运行

默认仅将 Web 服务绑定到 `127.0.0.1:8000`。如需远程访问，请自行配置反向代理和访问控制。

## 首次安装 v0.3.1

```bash
git clone https://github.com/Rabbit0007/Rabbit.git
cd Rabbit
git checkout v0.3.1
cp .env.example .env
cp dispatch.yaml dispatch.local.yaml
chmod 600 .env dispatch.local.yaml
```

编辑 `.env`，为以下三个服务令牌分别填写不同的随机值；可以用 `openssl rand -hex 32` 生成。不要把模型密钥放进 `.env`。

```dotenv
CAIRN_INTERNAL_TOKEN=<随机值 A>
CAIRN_DISPATCHER_INTERNAL_TOKEN=<随机值 B>
CAIRN_WORKER_EGRESS_PROXY_TOKEN=<随机值 C>
```

编辑 `dispatch.local.yaml`，将 `PI_API_KEY: replace-with-your-model-api-key` 改为自己的模型密钥。4 个 Worker 共用 YAML 锚点；只需在第一个 Worker 的 `env` 里修改一次。如更换模型，还需同步修改 `PI_MODEL`、`PI_BASE_URL`、`PI_PROVIDER_API`。

`dispatch.local.yaml` 和 `.env` 已被 Git 忽略。不要把它们上传到公开仓库或作为工单附件。若容器无法连接 Server，检查本地配置中的 `TSEC_SERVER_HOST` 是否为任务容器实际可访问的地址。系统服务之间的地址由 Compose 配置，不应随意修改 `server: http://rabbit-pentest-server:8000`。

```bash
docker compose config -q
docker build --platform linux/amd64 -f container/Dockerfile.pi -t rabbit-pentest-worker:pi-0.84.4 .
docker compose build pentest-server
docker compose run --rm pentest-server uv run cairn migrate
docker compose up -d
docker compose ps
```

独立的 `cairn migrate` 命令初始化空数据库。普通 Server 启动只校验 migration version 和 checksum，不会修改 schema。当前 ordered schema 包含 additive v3 `rabbit:evidence-conditions:v3`，checksum 为 `44174f187cb122016ca4c7859ab02c69ec8deee844e4fe36f1392454594cc599`；它不回填 Fact，也不在 migration 时写 event 或 revision。v3 的 SQL 使用 `WITHOUT ROWID` evidence child history、declared-key/explicit-rowid event guards 和 actual evidence `rowid=-1` AFTER INSERT rollback，在 recursive triggers off 时仍保证 evidence TEXT storage class/character+byte bounds、36-character/36-byte scope ID、event-time-ordered append-only origin/generation/assertion history 和 Project 删除 cascade，同时保留 unrelated explicit `-1`/mutation 与 auto evidence rowid allocation。SQLite 对人为构造的 malformed native TEXT 不作为 UTF-8 validator；matched evidence receipt/history TEXT 与 numeric-affinity field 会先经 `typeof`/BLOB 读取并 strict decode，普通 UTF-8 严格校验由 typed HTTP/application boundary 负责。旧 Server 无法打开已迁移到 v3 的数据库，回滚必须恢复迁移前验证过的数据库、artifact 和 runtime journal 整体备份，不能原地删除表或版本行。

浏览器打开 `http://127.0.0.1:8000/`，注册第一个账号。启动日志可用 `docker compose logs -f pentest-server pentest-dispatcher` 查看。首次构建会下载 Node、Python 依赖和 Worker 镜像，时间取决于网络。

镜像构建会执行 `npm ci` 和 `npm run build`，无需在宿主机预装 Node。使用 Docker Desktop 时，要允许访问项目目录，并确保 Docker 守护进程可启动任务容器。

## 从现有仓库升级

1. 停止正在执行的 Project，并记录 `docker compose ps` 和 `git status`。停止 Dispatcher 和 Server，确保 report agent 在内的所有数据库写入进程均已退出。

   ```bash
   docker compose stop pentest-dispatcher pentest-server
   ```

2. 在所有写入进程停止后复制整个 `datas/cairn/` 目录。不要把 `.db`、`-wal` 和 `-shm` 文件拆开复制。同时保存同一时点的 `.rabbit/`、`datas/runtime/` claim/recovery journal、`rabbit-pentest-artifacts` volume、`.env` 和 `dispatch.local.yaml`。在副本上检查 `PRAGMA integrity_check`、`PRAGMA foreign_key_check`、Project/Fact/Goal/Step/Finding 数量和截图 hash，并实际验证恢复流程。每个数据库同一时刻只运行一个 migration 进程；并发 migrator 不属于支持的升级流程。
3. 如果旧配置把模型密钥写入 `dispatch.yaml`，先移到 `dispatch.local.yaml`，并确认 Git 会忽略该文件。不要提交密钥，也不要在备份检查日志中输出密钥。
4. 保存本地改动后 checkout 新代码并构建 Server 镜像。先把数据库副本放入容器可读的独立路径，并在副本上执行 migration。

   ```bash
   docker compose build pentest-server
   docker compose run --rm pentest-server uv run cairn migrate --db-path /root/.local/share/cairn/cairn-migration-check.db
   ```

5. 在验证副本上检查 schema version/checksum、ID 和引用、Finding projection、截图 bytes/hash。升级到 v3 时还要运行 `PRAGMA foreign_key_check`，确认 `evidence_condition_versions` / `fact_condition_assertions` 为空（无 backfill）或只包含升级后明确提交的数据，并核对 v1/v2 migration row 的 source/checksum 未改变。确认旧 binary、数据库、artifact 和 checkpoint 的匹配备份能够恢复后，才能迁移 live 数据库。

   ```bash
   docker compose run --rm pentest-server uv run cairn migrate
   docker compose up -d
   docker compose ps
   ```

6. 检查浏览器登录、graph 查询、报告 projection 和 Worker 连接。若验证失败，先停止新 writer，并把失败 cutover 的当前数据库、新 artifact 和 checkpoint 保存到隔离 snapshot，标记需要导出或 reconciliation 的升级后变更。之后再恢复相互匹配的旧 binary、数据库、artifact 和 checkpoint snapshot。恢复后的 Project 保持 stopped，直到外部效果和 checkpoint 已核对。不要通过删除新列执行 down-migration。

Compose 的默认 Server command 不执行 migration。数据库存在 pending migration 或 checksum 不匹配时，Server 会拒绝启动。升级时按上述步骤单独运行 migration，不要把 migration 隐藏在 `docker compose up` 中。

升级不会自动删除 `datas/cairn/` 或 named volume。`docker compose down -v` 会删除数据，因此此流程不使用该命令。非 Compose 部署应先单独运行 `cairn migrate --db-path <database path>`，再对同一路径运行 `cairn serve --db-path <database path>`。这两个命令都是跨平台 Python CLI，不需要 shell 脚本、WSL 或 Git Bash。

## 日常操作

```bash
docker compose ps
docker compose logs -f pentest-server pentest-dispatcher
docker compose down
```

Server 数据库位于 `./datas/cairn/`；部分运行证据位于 Docker volume `rabbit-pentest-artifacts`。Worker 配置保存在 `dispatch.local.yaml`，Web 管理页对 Worker 的修改也会写入该本地文件。前端或后端源码变动后需要重新执行 `docker compose up -d --build`。

## 常见问题

- **页面缺少样式或脚本**：确认使用 v0.3.1 的 Dockerfile 重建镜像；本版本在镜像构建时生成前端静态资源。
- **Worker 测试失败**：检查模型密钥、模型名和 Base URL；确认任务容器能访问 `TSEC_SERVER_HOST` 指向的 Server。模型服务不可用不会阻止 Web 页面启动。
- **服务无法启动**：检查 `docker compose config -q`、`docker compose ps` 与相应服务日志；确认 8000 端口未被其他程序占用。
- **已有本地配置不生效**：Compose 默认挂载 `dispatch.local.yaml`。如使用别的文件，可设置 `CAIRN_DISPATCH_CONFIG` 为仓库根目录内的配置文件名。
