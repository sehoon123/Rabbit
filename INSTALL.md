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

独立的 `cairn migrate` 命令初始化空数据库。普通 Server 启动只校验 migration version 和 checksum，不会修改 schema。当前 ordered schema 的 v1–v7 statement/source/checksum 保持 byte-exact。其后单独追加 additive v8 `rabbit:events-by-execution:v8`（1 statement，checksum `bc652afee206a98f7392dc9b8ba90b472ac58e7aeb4b4b6fc220c2eba252a5e3`）：仅创建 general `events(project_id,execution_id,event_seq) WHERE execution_id IS NOT NULL` partial index，不做 preflight/backfill，不建 table、不写 event/revision。正常 TEXT terminal lookup 仍保留 v6 exact predicate；v8 支持 unforced bounded exact-execution continuation lookup，以及用 plain equality columns/typed parameters 检查 Project、execution、terminal/continuation tag 的 BLOB/mixed storage aliases，不使用 CAST predicate。Receipt miss 在任何 staging 前拒绝既有 exact-execution continuation；receipt miss 与 replay 都拒绝 terminal/continuation identity alias。Server producer/replay 仍为 `N2c3a review_pending`，Dispatcher intake 仍 absent；N3 后续 migration 从 v9 开始。旧 Server 无法打开 v8 数据库；回滚必须停止新 writer，并恢复迁移前匹配的数据库、artifact 和 runtime journal 整体备份，不能执行 in-place down-migration。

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

5. 在任何 live v5 cutover 前，用只读 inventory 脚本检查数据库内冻结的 Decision snapshot 和 Dispatcher recovery journal。以下命令从对应 Compose service 启动一次性容器，因此使用 service 已挂载的路径和文件权限，不依赖宿主机用户能否读取数据库或 `0700` recovery namespace。保持所有 writer 已停止，并先确认第 4 步构建的镜像包含当前脚本。

   通过 `pentest-server` 的数据库挂载检查默认 Server 数据库；如果部署维护多个待升级数据库副本，请对每个容器内路径重复执行。脚本以 nonblocking、no-follow 方式打开已停止的主数据库及当时存在的 `-wal`、`-shm` sidecar，要求它们都是普通文件，再把 bytes 复制到私有临时目录。复制前后会核对完整 source set 的存在状态、文件身份、大小和时间戳；任何变化都会使 scan incomplete。SQLite 只打开私有副本，原路径不会生成或改写 sidecar。

   ```bash
   docker compose run --rm --no-deps -T pentest-server \
     python /cairn/scripts/inventory_old_v2.py \
     --database /root/.local/share/cairn/cairn.db
   ```

   再通过 `pentest-dispatcher` 的 runtime 挂载递归检查 Decision recovery store。脚本拒绝 recovery root 中的 `..`，从可信文件系统 anchor 开始，以 descriptor-relative、nonblocking、no-follow 方式打开每个已有祖先、root 和树内目录。JSON 也通过已打开目录的 descriptor 做 no-follow 打开和身份核对，不使用验证后的 pathname 再读取；有效或 dangling symlink 都不会被跟随。随后脚本解析 journal 外层 record 及非空 `snapshot_json` 的内层 JSON：

   ```bash
   docker compose run --rm --no-deps -T pentest-dispatcher \
     python /cairn/scripts/inventory_old_v2.py \
     --recovery-root /cairn/.runtime/decision-recovery
   ```

   每条命令都只输出一行确定性 JSON。完成且未命中时，摘要包含 `"complete":true`、`"clean":true`、`"exit_code":0`，进程退出码为 0。显式指定但不存在的 recovery root 被报告为 `"root_missing":true`，并按已完成、零文件的 clean scan 处理；其他目录遍历、权限、文件类型、读取、JSON 或数据库 schema/query 错误都会使 scan incomplete。

   **只有两条命令均以 0 退出，才允许继续 cutover。** 退出码 2 表示完整 scan 命中一个或多个缺少 required `condition_history` 的旧 draft `rabbit:evidence-current-use:v2` snapshot；退出码 1 表示存在错误或 scan 不完整，即使同时已有命中也优先返回 1。两者都必须停止 cutover，先解决 compatibility 或 inventory 错误。保留数据库和 journal 的原始 frozen bytes；不得原地补写或重写，也不得因为已存 SHA-256 digest 有效就推断 parser compatibility。Digest 只证明 bytes 未变，不能补足缺失的 required witness。
6. 在验证副本上检查 schema version/checksum、ID 和引用、Finding projection、截图 bytes/hash。升级到 v8 时还要运行 `PRAGMA integrity_check` 与 `PRAGMA foreign_key_check`，确认没有 event/revision/backfill，v1–v7 migration row 的 source/checksum 未改变。分别用 actual terminal lookup predicate、exact model-child predicate/`LIMIT 9`、exact continuation query 和 typed alias probe 的 `EXPLAIN QUERY PLAN` 检查 unforced plan；terminal 保留 exact v6 predicate并使用 v6 或 general v8 index，model-child 使用专用 v7 index，后两个必须选择 general `events_by_execution` v8 index。确认 query 没有 `INDEXED BY` 或 CAST predicate，同时保留 v5 的 model tag/marked parent guard 与 v4/v5 partial-index 检查。确认旧 binary、数据库、artifact 和 checkpoint 的匹配备份能够恢复后，才能迁移 live 数据库。

   ```bash
   docker compose run --rm pentest-server uv run cairn migrate
   docker compose up -d
   docker compose ps
   ```

7. 检查浏览器登录、graph 查询、报告 projection 和 Worker 连接。若验证失败，先停止新 writer，并把失败 cutover 的当前数据库、新 artifact 和 checkpoint 保存到隔离 snapshot，标记需要导出或 reconciliation 的升级后变更。之后再恢复相互匹配的旧 binary、数据库、artifact 和 checkpoint snapshot。恢复后的 Project 保持 stopped，直到外部效果和 checkpoint 已核对。不要通过删除新列执行 down-migration。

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
- **本地 Pi 包装脚本的模型**：卡片优先显示 Worker 配置中的模型。如果没有 `PI_MODEL`，Dispatcher 可从 `PI_CLI_COMMAND_JSON` 指定的绝对路径 shell 脚本（或 `[shell, "/绝对路径/脚本"]`）读取 `--model ID` 或 `--model=ID`，通过 `GET /api/workers/config` 的只读 `display_model` 返回。支持不超过 16 KiB 的普通文件、简单 shell 设置和最后一条 `pi …` 或 `exec pi …` 命令。不执行脚本、不展开变量、不改写环境或运行时模型来源；动态模型、分支、二进制或无法识别的脚本仍显示“模型未配置”。
- **最后心跳为空**：Worker 的心跳是任务租约续期，不是定时在线探测。连接测试成功、轮询状态或仅创建项目都不会产生心跳。`GET /api/workers` 在 Dispatcher 未提供心跳年龄时，按 Worker 名称读取 Server 最近一次成功的自动 Decide/Execute 心跳回执；有历史回执时即使现在空闲也会显示相对时间。从未运行过任务或没有保存的心跳回执时，卡片显示“没有记录的任务心跳”，不表示连接测试失败。
- **服务无法启动**：检查 `docker compose config -q`、`docker compose ps` 与相应服务日志；确认 8000 端口未被其他程序占用。
- **已有本地配置不生效**：Compose 默认挂载 `dispatch.local.yaml`。如使用别的文件，可设置 `CAIRN_DISPATCH_CONFIG` 为仓库根目录内的配置文件名。
