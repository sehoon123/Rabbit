# Rabbit 协作探索协议

## 定位

Rabbit 把一次智能渗透测试或目标导向探索建模为一张持续增长的事实图。系统不把 Agent 的输出当成一次性答案，而是要求每个关键结论都落成可追溯的节点和边。

协议的目标是：

- 让多人和多个 Agent 在同一个项目里协作。
- 让每个发现都能追溯到它的前置事实和探索动作。
- 让项目可以停止、恢复、重开，而不是只能一次性跑完。
- 让漏洞报告、时间线和复盘材料都来自同一份结构化记录。

## 核心对象

### Project

Project 是一个完整测试任务。

每个 Project 至少包含：

- `title`：项目名称。
- `status`：项目状态。
- `origin`：起点事实。
- goals：完成条件集合。
- facts：已确认事实集合。
- steps：探索动作集合。
- findings：结构化发现集合。
- hints：提示集合。

项目状态：

| 状态 | 含义 |
| --- | --- |
| `active` | 正在运行，允许 Agent 和人工继续写入探索结果 |
| `stopped` | 硬停止，不再派发新任务，可恢复 |
| `completed` | 当前目标已完成，不再接受探索写入 |

`completed` 不是永久终局。如果后续人工确认完成判断不充分，可以通过 reopen 回到 `active`。

### Fact

Fact 是已经确认的事实。Rabbit 里的事实只追加，不覆盖历史。

示例：

```text
f001: 目标 10.0.0.5 开放 80 和 8080 端口
f002: 8080 暴露 Spring Boot Actuator
f003: /env 泄露数据库连接信息
```

Fact 应该写结论，不应该直接塞大段原始日志。原始扫描结果可以用文件路径或摘要引用。

Additive migration v2 已实现 canonical `fact_sources(project_id, fact_id, source_fact_id)` 存储基础：两端 Fact 必须属于同一 Project，禁止自引用，并支持按 source 反向查找。既有 Fact 的直接来源未知，因此不会回填。该基础在文档化的 offline single-migrator 升级流程下为 GPT-6.2 `accepted_with_notes`。

Evidence operator protocol 使用既有 `POST /projects/{project_id}/evidence/commands` 与 required `Idempotency-Key`。除 A1 的 `bind`/`advance`/`retract` 外，strict `command` union 包含 `conflict_candidate`、`confirm_conflict` 和 `supersedes`；只接受 authenticated session operator，internal token 被拒绝，body 不接受 actor/authority。Conflict command 使用 canonical 两 Fact ID 与一个 `{kind:"fact",fact_id}` 或 `{kind:"artifact",artifact_id}` support；confirmation 可带 earlier matching `candidate_event_seq`。Supersession 是 directional replaced→replacement，禁止 self edge、第二 outgoing edge 和 cycle。每个 fresh accept 产生一个 null-execution typed event、一个 receipt，并使 K/P/E 各加一；same-key canonical replay 返回原 result/headers。

Immutable relation events 是 projection authority/source，receipts 仅是 replay records；migration v4 不创建 relation child table，并在替换 v3 guards 前拒绝任何 pre-existing relation-tagged event。Shared history read 将 relation rows 限制为 1,024 条；跨 condition/relation 六种 immutable event 的 commitment validation 扫描所请求的完整 prefix，不受 witness cap 限制。没有 evidence history 的 ProjectDetail 省略 `evidence`，condition-only history 保持 prior `rabbit:evidence-current-use:v1` exact bytes。有 relation history 时仍使用 draft `rabbit:evidence-current-use:v2`，并要求 `condition_history`：它按 E 递增公开最小 bind/advance/retract transition（Fact、ConditionRef、scope-creation flag 与 assertion predecessor），relation-only Project 输出 `[]`。Strict parser 用线性 reducer 从该 witness 重建 exact heads 与每个 Fact 的 condition assessment/audit E/type，拒绝缺失 predecessor、重复 scope creation、跳代、future/nonexistent version、no-op bind、无 live bind 的 retract，以及任意 condition/relation E collision；older-version bind 合法。Witness 不公开 reason、label、actor、timestamp、hash、commitment、revision 或 raw payload。Producer/parser 同时限制最多 4,096 transitions 与 condition-history array 的 1 MiB RFC 8785 bytes，且不截断；它们仍叠加既有 1,024 relation cap 和总 projection/snapshot caps。Receipt/prefix commitment scans 不受 witness cap 限制。Fresh relation write 与已有 relation 的 fresh condition write 都在 event/child staging 后、receipt/commit 前 preflight prospective snapshot，失败原子 rollback；condition-only v1 直到首条 relation 才受 witness cap。Frozen Decision bytes/SHA 保留 witness，stored recovery 原样读取；Decide YAML 只移除 `condition_history`，保留 current-use summaries/relations，Execute evidence-free 路径不变。`relations[].reason` 仍是不受信任的 operator evidence，不进入 `operator_context`。Fresh apply 继续 exact 比较 frozen/live relation sequence；PlanDelta、model-origin intake、DecisionContext、resource、UI/localization 和 report wire 均未增加 relation 字段。

N2c3a Server producer 在保持 exact v1–v7 migrations/checksums 与 operator command wire 不变的前提下，把 reader 接到 Decision apply。Additive v8 `rabbit:events-by-execution:v8`（1 statement，checksum `bc652afee206a98f7392dc9b8ba90b472ac58e7aeb4b4b6fc220c2eba252a5e3`）只增加 non-null execution 的 general `(project_id,execution_id,event_seq)` partial index；无 preflight/backfill/table/event/revision，N3 从 v9 开始。`PlanDeltaRequest` 可选携带最多 8 个 canonical `conflict_candidates` 和 iff-nonempty 的 strict `candidate_model`；candidate 计入既有 64-operation cap，unordered endpoint/list 在 request hash 前归一化，重复 pair、recursive duplicate JSON member 和超过 1 MiB 的 raw apply body 被 bounded non-echo error 拒绝。Unsupported non-JSON media type 在读取 stream 前返回 controlled 415；JSON、`application/*+json` 与缺失 media type 仍走 1 MiB bounded stream。`mock` model source 必须使用 null ID；非 null ID 是最多 128 ASCII 的 conservative shared identifier grammar，拒绝 whitespace/control、credentials 和 endpoint syntax。Absent/empty candidates 在 serialization 中省略，因此 candidate-free request bytes/hash 保持不变。`PlanCommit.conflict_candidate_results` 仅在提交 proposal 时出现，并为每个 canonical pair 返回 `recorded|already_recorded|already_confirmed` 与 authoritative E；candidate-free response bytes 保持不变。

Fresh apply 在 receipt miss 后使用 exact frozen/live relation fence；所有 endpoint/support 即使 redundant 也必须同时由 frozen snapshot 授权且仍属于 current same Project，Artifact 只可来自 frozen Fact 或 frozen relation view。Confirmation disposition 优先；只有 new pair 进入 prospective reducer/1,024 cap。Graph CAS、P effect 和 acknowledged frozen K/E 不变。Terminal parent 先写，new children 按 pair canonical order 连续写，existing completion continuation 最后写；children 只增加 E，不增加 K/P，也不触发 scheduler。Parent 只有存在 new child 时才含 strict v1 manifest；all-redundant 和 candidate-free 都无 marker。Execution terminal state、graph、parent/children/continuation 先 stage，再执行 prospective ProjectDetail/evidence preflight，receipt 最后写；任一失败由同一 transaction 回滚。

Public GET 使用 operator/model strict envelope union：operator shape 不增加字段；model shape 强制 execution ID、internal service actor、`actor_kind=model`、`authority=model_proposal` 与 execution provenance。Marked `decision.applied|incomplete` parent 的 strict v1 manifest 只提交 post-apply K/P 和 ordered child E/envelope SHA-256；compact relation audit 只公开 model actor/authority/time、execution/epoch/generation、parent E 和 model source，不公开 apply request/key commitments 或 reason 以外的 raw payload。

Reader 在 transaction-local bounded verification 中检查 parent Project/execution/actor/time/outcome、同 execution 唯一 terminal row、execution owner/epoch/generation，以及逐 parent 加载的 digest-checked canonical frozen snapshot。Snapshot 在取 bytes 前先检查 SQLite type/byte length/digest并执行同一 8 MiB cap；event/execution/terminal 的其他 SQL projection 也按各字段 strict byte bound 使用 `CASE` sentinel，oversize raw TEXT/BLOB 不返回 Python。Frozen relation fence 比较 basis E 处完整 typed v2 relation view（含 support、reason 和 compact audit/origin），相等后才允许 prior relation Artifact refs；shared batch verifier 还要求每个 committed sibling 的两个 Fact endpoint 与 support ref 都仍是 live same-Project object，即使 GET 只请求第一 child或 condition prefix。每个 committed batch 必须按 canonical Fact pair 严格排序且 pair 唯一，并把 pre-parent sequence 与全部 siblings 送入 shared reducer。Revision accounting 先按可用 E slots验证 prior evidence anchor→basis，再允许 `0 <= manifest.K-basis.K <= parent.E-basis.E-1`，要求 exact apply P effect，最后 children 只推进 E而不移动 K/P。Operator relation query 保持原 three-tag filter；model rows和 marked parents分别走 v5 indexes后按 E merge，1,024 relation cap不变。Additive v6 `rabbit:model-terminal-events-by-execution:v6`（1 statement，checksum `8f079824501c2436bc6e9740a08db0caa35f5dcd3b50798bc0b157bb3d9b978a`）保留 exact v1–v5 pins，只增加 `(project_id,execution_id,event_seq)` partial covering index；actual terminal query带同一 non-null/two-type predicate和 `LIMIT n+1`，unforced 使用它。Missing committed child、missing live sibling ref和 storage corruption统一为 `INVALID_EVIDENCE_HISTORY`。Apply replay 另用 explicit historical mode：对每个 proposal-bearing replay 验证 parent-1 以前完整 operator/model relation prefix与 evidence commitments，把 exact full views 与 frozen snapshot 比较后才分类；它验证 normalized body、strict receipt/metadata/results、独立 delta-derived completion/result kind、PlanCommit-bound manifest K/P、parent manifest、exact child set/order/digests/origin、continuation placement和 response hash，但不依赖 current Project ceiling、lease/epoch/graph/live refs。Exact execution model-child query 使用 v7 exact predicate与 `LIMIT 9`，包括 zero-manifest replay，并只比较 E set，不解码 unrelated execution/later rows；receipt cutoff 之后的 unrelated corruption不影响 earlier replay。Receipt-found ownership/snapshot/stored JSON/model corruption统一为 `INVALID_APPLY_RECEIPT`。Receipt miss 遇到同 execution terminal 或 continuation 时同样 fail closed，不会二次写入；receipt miss 与 replay 还会用 v8 index、plain equality columns 和 TEXT/BLOB typed parameters 对 Project/execution/type 的七种 mixed storage identity 做有界 probe（排除正常 all-TEXT path），任何 terminal/continuation alias 都是 `INVALID_APPLY_RECEIPT`。正常 TEXT terminal query 保留原 exact predicate，不使用 CAST predicate；不同 execution 的 row 被忽略。Server N2c3a 的 final focused suite 为 **1,110 passed**，GPT-6.2 Sol 最终复审为 `No issues found / ACCEPTED`。Dispatcher intake/checkpoint/client/prompt/mock/recovery、UI/provider/network 仍未接线；在 N2c3b 前不得产生 production candidate write；N3 使用 v9。

S2a Server/client foundation 已实现，两个 GPT-6.2 wire/replay review rounds 的 findings 已修复并完成本地验证，final acceptance 仍 pending：internal host 可在 exact Execute identity 下调用 `POST /projects/{project_id}/steps/{step_id}/facts` 发布零个或多个 live Fact，再调用 `POST /projects/{project_id}/steps/{step_id}/finish` 以同一 execution 产生的既有 Fact 结束 Step。两个命令都要求 `Idempotency-Key` 与 execution/epoch/generation headers；key 按 execution 隔离，并支持 terminal 后的原 receipt replay。renewable lease timestamp 不是 immutable command identity；client 只比较 execution ID/epoch/generation，并另外校验返回 lease 的 canonical 格式。Replay 以 receipt 的 `(project_id,event_seq)` 主键读取单个 event，绑定 request/body、Fact 或 terminal Step、receipt/event time 和 historical lease。publish 增加 K/E、不增加 P；finish 增加 P/E、不增加 K。Strict publish 要求 inference 至少一个 source Fact，observation 和 negative-result 至少一个 Artifact；`execution_error` 也必须有 Artifact，这是在独立 trusted evaluator/controller path 出现前有意采用的更严格规则，不存在 trusted flag 绕过。Relation audit 保留 exact count、full-list digest 和固定大小的 per-ID SHA-256 sample，所有 relation 仍完整持久化。Fact/ProjectDetail 按确定顺序公开 producer、kind、created time、source 和 artifact provenance。Worker 只能引用同 Project 且 `execution_id IS NULL` 或属于自身 execution 的 artifact，不能引用另一 execution 的 artifact。Compatibility conclude 仍是原子 final-Fact 路径，并把 Step source relations 复制为 final Fact 的 canonical `fact_sources`。Controlled ToolDispatcher core 已由 GPT-6.2 Sol 最终复审判定为 `accepted_with_notes`；已启动 daemon transport 的有界残留和 Windows native `not_run` 是 notes；CLI bridge、SDK、context/resource/security/target 均未实现，且不作性能声明。S1 Unit C 仍是 WIP，已在本地修复 review findings。

### Goal

Goal 是完成条件。顶层 Goal 在项目创建时生成，Decide 可以创建子 Goal，也可以删除未被 Step 引用的子 Goal。

字段语义：

- `parent_goal_id`：父 Goal，顶层 Goal 为空。
- `status`：`active` 或 `completed`。
- `priority`：优先级。
- `completion_description` / `completed_by`：完成说明和完成者，在 Goal 完成时写入。

所有 Goal 都完成（包括子 Goal）后，项目进入 `completed`。

### Step

Step 是一次探索动作，表示从一个或多个 Fact 出发，尝试得到新的 Fact。

Step 的典型生命周期：

```text
created -> claimed -> heartbeat -> concluded
                  \-> released
                  \-> timeout
```

字段语义：

- `from`：一个或多个源 Fact。
- `description`：要探索的问题。
- `goal_id`：所属 Goal。
- `creator`：谁提出这个方向。
- `worker`：当前谁在执行，或最终由谁产出结论。
- `to`：结论 Fact，未完成时为空。

多个 `from` 表示一次探索依赖多个已知事实，Rabbit 会把它视作同一个探索动作的多源输入，而不是丢掉其中某个事实。

### Finding

Finding 是 Execute 阶段原生输出的结构化发现，必须关联产生它的 Fact。漏洞视图和报告只投影 Finding，不从普通执行日志推测漏洞；kind 不属于漏洞类别或没有关联 Fact 的 Finding 仍会保存，但不会进入漏洞报告。

`Finding.data` 是开放的 JSON 对象。创建 Finding 或首次提交 conclude 时，先忽略下表中的只读字段，再验证可写保留字段的类型。类型不符时返回 `422`，不提交写入；未列出的 JSON 字段原样保存。

| 字段 | 类型 |
| --- | --- |
| `evidence`, `remediation` | 字符串数组；单条证据也必须写为 `["证据"]`，不接受单个字符串 |
| `proof_packets` | 对象数组，每个对象的键和值均为字符串 |
| `location`, `proof`, `impact`, `endpoint`, `vulnerability_class`, `url` | 字符串 |
| `input_point`, `permission_condition`, `affected_location` | 字符串或 `null`（未提供） |
| `report_enrichment` | 对象；其中供报告使用的 `title`, `description`, `location`, `proof`, `impact` 为字符串，`remediation` 为字符串数组 |
| `report_enrichment._evidence_fingerprint` | 字符串；服务端管理的只读证据指纹（output-only）。读取已完成报告补充的 Finding 时可能返回；写入时忽略客户端提供的值，不保存到新 Finding |

漏洞视图从旧记录中排除类型错误的字段，保留 Finding 及其他有效字段；缺少展示证据时回退到 Finding 描述。身份字段不合格的历史 Finding 不会因此与其他 Finding 合并。读取不改写源数据，也不改变已提交 conclude 的原始 receipt replay。

### Hint

Hint 是提示，不是事实。

适合放：

- 人工给 Agent 的方向建议。
- 当前阶段的策略判断。
- 不确定但值得尝试的线索。
- 项目停止期间补充的上下文。

Hint 不参与因果链，不能替代 Fact。一个发现只有被确认后才应该写成 Fact。

## 协作规则

### 事实只追加

Rabbit 不修改历史事实。状态变化也通过追加新 Fact 表达。

例如：

```text
f010: 已拿到 host-a 的 shell
f018: host-a shell 已断开，最后一次可用时间为 14:32
```

后续 Agent 同时看到 `f010` 和 `f018`，自行判断当前可用性。

### Step 需要认领

Agent 执行探索前需要 claim Step。claim 成功后，系统通过 heartbeat 判断 Worker 是否仍然存活。

如果 Worker 超时，Step 会回到可认领状态，其他 Worker 可以继续处理。

### 结论必须落 Fact

探索完成时，Step 不能只写一段日志。它必须产出一个新的 Fact，并通过 `to` 指向这个 Fact。

这保证了：

- 图上能看到探索路径。
- 漏洞报告有结构化来源。
- 时间线能还原执行过程。

### Project Decide Lease

Rabbit 支持项目级 decide lease，用来表示“某个 Worker 正在对整个项目做一次态势判断”。

自动化主机使用执行身份化接口：

- `POST /projects/{project_id}/decisions/claim`
- `GET /projects/{project_id}/decisions/{execution_id}/snapshot`
- `GET /projects/{project_id}/decisions/{execution_id}/state`
- `POST /projects/{project_id}/decisions/{execution_id}/heartbeat`
- `POST /projects/{project_id}/decisions/{execution_id}/apply`
- `POST /projects/{project_id}/decisions/{execution_id}/release`

这些接口只接受 internal host 身份。`state` 是 exact project/execution/owner/epoch/generation 的只读 authority view，返回 stored status/reason/lease、current 判定和 Project status；它不拥有或推进 lifecycle。所有 POST 都要求 `Idempotency-Key`；snapshot、state、heartbeat 和 release 要求 `X-Rabbit-Execution-Id`、`X-Rabbit-Project-Epoch` 和 `X-Rabbit-Generation`。claim/heartbeat/release 响应提供完整 execution/epoch/generation/lease、输入 K/P/E、snapshot SHA-256 和 receipt replay header。snapshot GET 不要求 lease header，返回 claim 时持久化的原始 UTF-8 JSON bytes，绝不从当前图重建。

claim 在一个写事务中建立 `kind=decide` execution、不可变 RFC 8785 `ProjectDetail` snapshot、display lease、`decision.claimed` event 和 receipt。同 actor/key/body replay 返回原始 body、身份和输入 revision，即使当前图或 execution 状态已经变化。Heartbeat、apply 和 release 以 execution tuple 而不是 worker 字符串为权威。

Apply 接受 strict `PlanDeltaRequest`：总操作最多 64，单项 source 最多 64，ID/client key 最多 256 字符，description 最多 16 KiB **UTF-8 bytes**，canonical body 最多 1 MiB；body 中参与 canonicalization 的 priority 使用 I-JSON 安全整数范围 `-(2^53-1)..2^53-1`，DecisionBasis 与 PlanCommit revision 使用 `0..2^53-1`（identity headers 的 parser/storage 范围仍为 SQLite signed-64-bit；apply request hash 会把 identity 放入 RFC 8785 envelope，因此 apply 的有效 identity 还必须处于 I-JSON safe integer 范围，超出时返回 422）。Live K/E fences are decoded internally through the nonnegative SQLite range so capacity exhaustion and impossible K/E history can be distinguished from stale authority; every event/P/terminal-epoch increment is preflighted before graph writes. mutations、completion、typed no-op 三种逻辑结果必须且只能选择一个。引用权限以 stored snapshot ID 为准；frozen `reconciliation_required_step_ids` 在 caller validation 中既不能作为 update target，也不能支撑 `work_remains`，apply 持锁时再查 current `reconciliation_required`。Frozen 或 current quarantined Step 均不计入 useful frontier，completion 的 frontier 查询也只计非 quarantined Step；exact `step.retry_declined` 与其绑定的 Execute lifecycle 在并发发生时只产生 `STALE_DECISION_FENCE`，不能被误报为 Project history corruption。Apply 在一个 `BEGIN IMMEDIATE` 中以 input P/epoch/owner/generation/display/unexpired lease 做 CAS，直接应用全部 graph mutation、只增加一次 P（typed no-op 不增加），acknowledge stored input K/E，terminalize execution 并保存 `PlanCommit` receipt。Current K/E 的并发增长不会拒绝 apply，且不会被越过 acknowledge。Typed `terminal_limitation` 返回 `succeeded/incomplete`、不增加 P，并代表已审阅 stored input；Dispatcher Unit C 必须 backoff，不能从同一 basis 自旋。Completion 后若仍有 active Goal 且无 executable frontier，会另记 scheduling-relevant `decision.continue_required`。

每个 Decision event payload 的 canonical bytes 与实际 JSON UTF-8 bytes 都不得超过 16 KiB。`decision.applied`/`decision.incomplete` 在持有 `BEGIN IMMEDIATE` 时预测并断言下一 event sequence，先构造最终 `PlanCommit`，再提交 canonical request hash、submission-key SHA-256、完整 response SHA-256、identity/basis/result kind。Created-map event sample 只包含 `client_key_sha256` 与 server ID，并保留 exact `total_count`；完整 mapping 仅在 receipt/PlanCommit 中并由 response digest 绑定。每个 receipt JSON 字段的 9,502,720-byte UTF-8 上限由 8 MiB snapshot、1 MiB canonical apply contribution 与 64 KiB fixed response/metadata overhead 相加得到；writer 使用 replay 相同的 serializer/validator，在 staged apply 超限时返回 controlled 413 并回滚整个事务。Strict receipt identity lookup 对 `(scope_key, actor_id, submission_key)` 的 8 种 TEXT/BLOB parameter 组合分别使用 plain indexed equality point query；只有唯一 all-TEXT row 合法，任何 mixed/all-BLOB lookalike 都视为 malformed。Replay 先做 exact-type metadata/body/event validation，再验证这些独立 commitment；历史 replay 不与 live ProjectMeta 比较，因此 rename、reopen 或 successor 不会改写原始响应。

Apply 的失败 detail 使用有界 code 区分 stale fence/identity、invalid PlanDelta、idempotency conflict、invalid existing receipt 与 unresolved authority。容量/历史/前瞻投影另使用 stable blocked codes：`PLAN_DELTA_TOO_LARGE`、`APPLY_RECEIPT_TOO_LARGE`、`EVIDENCE_RELATION_LIMIT`、`EVENT_SEQUENCE_LIMIT`、`EVIDENCE_PROJECTION_TOO_LARGE`、`DECISION_SNAPSHOT_TOO_LARGE`、`INVALID_EVIDENCE_HISTORY`、`INVALID_PROJECT_HISTORY`、`INVALID_PROSPECTIVE_PROJECTION`、`PROJECT_REVISION_LIMIT` 和 `PROJECT_EPOCH_LIMIT`。Dispatcher 只有在 proven stale 或 genuinely invalid plan/reference 时 exact-release；blocked code、receipt/idempotency/malformed success 保留 exact body/key 并进入 `needs_attention`，不得删除 candidate batch 或重跑模型。

V10 migration 为每个既有 Project 记录 `authority_commitment_cutover_event_seq`、`authority_commitment_cutover_status` 与 `authority_commitment_cutover_project_epoch`：三者分别固定迁移时已验证的 current E、Project status 与 epoch；新 Project 的 cutover 为 0、两个 state marker 为 null。迁移先证明 Project E 与该 Project 的最大 stored event sequence 完全一致，再原子增加字段。Cutover 及以前的 Release、Conclude 与 Stop/Resume event 可按 bounded legacy contract 验证；cutover 以后的对应 event 必须携带并验证 receipt authority commitment，不能通过删除新字段降级成 legacy evidence。新的 transitioned Stop/Resume event 还明确记录 `transition_kind=manual|operator_retry_on_resume`，并由 exact request、receipt、epoch、event timestamp/envelope 以及相邻 Stop/Resume 链共同验证；policy Resume 逐条绑定 auto-retry event 的 actor、historical Step/execution、K/P、submission key digest、request hash、timestamp 和 contiguous sequence，并在 Resume event 中承诺 ordered retry-authority digest；cutover 以前的 retry member 仍至少要求非空、非纯空白、最多 256 字符的 execution ID 与 event column 完全一致。损坏、改型或缺失的 post-cutover Stop authority 阻止 fresh Resume，不能降级成 manual；只有 migration markers 明确记录 stopped 且 current epoch 仍等于 cutover epoch，latest lifecycle transition 也未否定该状态时，才可走 legacy Stop compatibility。Eventless no-op receipt 仍走独立 replay contract，但 replay 必须仍匹配 current status/epoch，而且任何 key 下相同 request hash 的 transition commitment 都阻止其伪装成 no-op。Post-cutover Execute Claim event 必须承诺 exact claim receipt authority；Release、Conclude、Heartbeat 与 historical Apply 共用该 cutover gate，且 fresh Conclude 必须匹配 live Step 的 committed heartbeat tip。Fresh Release 与 Conclude 的 terminal timestamp 不得早于该 tip；时钟后退会在任何 terminal mutation 前返回 409，而不是提交一个随后无法 replay 的状态。Pre-cutover Conclude 的 bounded direct replay 仍接受旧 request 中非空 Finding `fact_id`，但独立验证实际 Finding→Fact link；historical Apply 只有在同一 pre-cutover Finding receipt 的原 request body 已不可重建时才把 stored request hash 作为 opaque commitment，其他 Claim、execution、heartbeat、Step、Fact、Finding、terminal event、response、metadata 与 revision join 仍全部必需。Status receipt writer/reader 共用 9,502,720-byte UTF-8 JSON bound；超限 status command 在 receipt/event commit 前以 `STATUS_RECEIPT_TOO_LARGE` 回滚，title 更新本身不受该 protocol bound 限制。Selected current Stop 以及 Resume replay 所验证的 prior Stop event timestamp 都通过最多 20 bytes 的 BLOB projection 做 local strict UTF-8 decode；错误 storage type、超限或 invalid UTF-8 只使 Resume authority fail closed，不改变全局 timestamp parser，也不吞掉其他 SQLite 错误。迁移不改写 event、receipt、execution 或 Step。

Execute Release 与 Conclude 的 terminal lease 来自完整验证后的 heartbeat-chain tip；Claim receipt 的初始 lease 只作为 chain root，不能覆盖后续 heartbeat。新的 Conclude event 同时绑定 receipt digest 与 terminal K/P；其 terminal K 与 P 都必须严格大于 Claim receipt 中的 K/P，因为成功 Conclude 原子增加两者。Historical Conclude 从原始 receipt 恢复 committed request；当前 Finding 只允许顶层 reserved `report_enrichment` projection 变化，ID、Fact link、其他字段与 base data 继续使用 type-exact 验证。

旧 `/decide/*` 和 `/reason/*` 是兼容 display lease，不是自动化 PlanDelta 路径；它们仍可用，但不能与 active automated Decision 重叠。Dispatcher 已切换到 stored snapshot/atomic apply，并以 journal receipt recovery 为最高优先级。

Decision success/release/expiry 都不会写 `cleanup_confirmed`。只有可信 supervisor lifecycle event 可将该位设为 1；operator host-reboot recovery 永远保持该位为 0，并以独立的 exact `cleanup.recovery_attested` event 解除 cleanup lifecycle blocker。Lifecycle 响应用 `cleanup_resolution=trusted_supervisor|host_reboot_attestation|unresolved` 明示两种 basis；协议没有隐式确认或绕过路径。

`POST /projects/{project_id}/steps/{step_id}/reconcile` 是 macOS 上已验证的 bounded Server contract，只接受 `service:dispatcher` internal host、`Idempotency-Key`、historical execution ID/epoch/generation、current stopped Project expected epoch，以及 strict exact body `{"disposition":"retry_safe","note":"..."}`（note 1..4096 字符）。Receipt miss 必须在一个 `BEGIN IMMEDIATE` 中证明 strict stopped Project、exact cancelled/expired Execute owner tuple、可信 `cleanup_confirmed=1` 或该 execution 的 exact `cleanup.recovery_attested`、open/unclaimed/no-outcome quarantined Step、current generation 为 historical+1，且 historical execution 未产生 Fact。成功只清除 `reconciliation_required`、再增加一次 Step generation、只增加 E、写一条 bounded `step.reconciled` 与 receipt；K/P、Fact/Finding、finish/claim/resume/cleanup 均不改变。Same-key replay 在 later resume/claim 和更高 Project epoch 后仍先 exact-validate original event/body/meta 并返回原响应；new key、stale/mismatch、missing cleanup、uncertain/succeeded/existing Fact 都用无 successor disclosure 的 conflict 拒绝。已有 receipt/event 无法精确验证时返回独立的 `reconciliation_receipt_unverifiable` code，client 必须保留原 key，不得当作 fresh command 的 definitive rejection。Session-authenticated `POST /projects/{project_id}/steps/{step_id}/retry-approval` 还要求 operator 审阅的 `X-Rabbit-Execution-Id` 与 `X-Rabbit-Generation`；strict receipt lookup、reviewed tuple binding 和 receipt-miss fresh eligibility 全部在同一个 `BEGIN IMMEDIATE` 中完成，不能由 Step ID 代选另一个 execution，也不能让 concurrent commit 或 malformed TEXT/BLOB receipt identity 绕过 replay validation。DB-derived historical epoch 必须在 I-JSON safe integer 范围内；超界 binding 走 receipt-aware unverifiable 路径，不能在 strict receipt lookup 前以普通 `422` 结束。UI 的 fresh approval 和 Resume 仍只在 exact stopped authority 下开放；已保留的 historical receipt command 则可在同 Project 的 current validated active/stopped/completed view 下原样重放，避免 completion 使 committed receipt 永久不可达。这里的 current validated view 要求 Project detail 与 lifecycle 都成功来自 latest request generation；旧 detail 只可继续显示，pending/failed refresh 不能授予 mutation authority。Strict client method 只供显式 trusted orchestration 使用，scheduler 与 cleanup 路径不调用它；automatic resume/reclaim、late-success authority、cleanup producer、Windows native contract 均不在此范围。Active Project 上对 open、unclaimed quarantined Step 选择“不重试”必须调用 session-authenticated `POST /projects/{project_id}/steps/{step_id}/retry-decline`，并携带审阅时的 `X-Rabbit-Expected-Project-Epoch`、`X-Rabbit-Execution-Id` 与 `X-Rabbit-Generation`。Server 在同一个 `BEGIN IMMEDIATE` 中验证 current active epoch、exact cancelled/expired execution、Step generation=historical+1、open/unclaimed/no-outcome quarantine 且 execution 未产出 Fact，再原子设置 `abandoned=1`、清除 `reconciliation_required` 并写入 exact `step.retry_declined` planning event；普通 Step `PATCH` 不得清除 quarantine。该处置不确认 cleanup、不重放 execution，也不删除历史。延迟请求不能处置 successor；Reopen 后的历史 execution 因 epoch 已变化而投影为 `retry_decline_allowed=false`，client 不得显示不可执行的处置按钮。Lifecycle projection 以 `step_abandoned`、`step_reconciliation_required` 与 `retry_decline_allowed` 明示当前 Step 状态和可用 action，并用 `autonomous_work_available` 区分“仍有安全替代工作”与“只剩 quarantine、必须人工处理”，使 client 能将 cleanup 的 future-Resume blocker 与当前 autonomous progress 分开显示。

保留的 Step/intent/Goal/完成/reopen 写接口在语义状态变化时，于原事务内只增加一次 planning revision 并写一条有界 planning event；无变化 PATCH 不增加 revision。可变 ID 审计元数据保留精确总数和排序后的前 32 个 ID，graph relation 仍保存命令请求的全部 source。Reopen 因创建 Fact 还增加一次 knowledge revision。Event authority 来自已认证 actor，request 中的 `creator`/`worker` 仍只是显示字段。Project list 额外返回 current K/P/E、acknowledged K/E、decide generation、服务端计算的 `decision_event_pending`、非负 `reconciliation_required_count` 与 sorted first-64 `reconciliation_required_step_ids`；count-only legacy response 可省略 sample，positive omitted sample 被标记为 incomplete，显式空/乱序/重复/数量不一致 sample 仍拒绝。`working_step_count`/`working_intent_count` 只统计与 current Project epoch、Step generation、active execution pointer 和 worker 完全匹配且未撤销的 claimed/running Execute；Step 上单独的 display worker 不构成 Running authority。`unclaimed_step_count` 排除 quarantined Steps，并要求 `active_execution_id IS NULL`，因此被 epoch fence 的 historical pointer 既不显示为 Running，也不伪装成可认领队列。Project summary 会在存在 claimed/running automated Decision row 时用 exact current epoch/generation/worker、未撤销状态与 live lease 过滤 display Decide；只有不存在 automated nonterminal row 时才保留 compatibility display。Lifecycle 的 autonomous-work 与 Running 判定复用同一 current automated Decision predicate；被撤销、过期或 superseded 的 automated row 不能借 stale display pointer 提供工作，只有不存在 automated nonterminal row 时 compatibility display 才仍有 authority。Lifecycle presentation 只把 current Decide/Execute authority 标为 Running；server-completed Project 才标为 Completed；可执行但未认领的工作标为 Waiting；active 且既无 current Worker、Decision trigger、可执行 Step，也无其他自治工作时标为 Needs review。普通 ProjectDetail body 在非空时携带完整、排序且唯一的 `reconciliation_required_step_ids`；空列表为兼容旧 snapshot bytes 而从序列化中省略。Scheduler headers 仍提供有界 sample 与 count authority；同一 GET 事务在 materialize expiry 并构建 detail 后返回 strict scheduler-only reconciliation/unclaimed headers、`claimable-v2` 格式的按调度顺序 bounded first-64 claimable Step generation map，以及 current `none|initial|knowledge|event` Decision trigger。响应同时提供 page offset 与 Project event-sequence snapshot；若仍有 claimable Step，则提供 next offset。Dispatcher 用 `scheduling_step_offset` 与 `scheduling_step_event_seq` 请求后续最多 64 项的 page。Server 只在 Event fence 仍 current 时返回相同排序/filter 的非空 continuation；body schema 不变。Dispatcher 有限遍历至 authoritative count，逐页验证相同 scheduling-relevant Project state/count/reconciliation/Decision trigger/fence、header reconciliation count/sample 与 body 完整 quarantine list 的精确一致、严格递增 offset、全局相对顺序和无重复 ID；任一 race、transport、decode recursion 或 malformed page 都在该 poll fail closed fresh admission，且不会创建新 key。成功组装的 page set 不跨一次 Claim 尝试缓存；下一次 fresh admission 必须重新读取 scheduling fence。该版本以 server map 明示 public Step body 无法表达的 stale `active_execution_id` 排除项，同时保留旧 `complete-v1` 的有界 generation evidence；当旧格式的 unclaimed count 超过其 64 项 map 时，该 map 不作为完整 fresh-admission allowlist，升级须按 server-first 顺序完成。Dispatcher 将全部已验证 page 的 authoritative generation map 用于 fresh Execute admission；旧 epoch checkpoint 归档后，只有仍在 map 中才可分配新 key；excluded pending journal 不进入该 lane，同 poll 继续选择 admitted work。Current-epoch `claim_pending` 若不在完整 current admission 中，只能在 current scheduling response 明确发布 `X-Rabbit-Scheduling-Claim-Receipt-Replay: route-v1` 时，用不在 public OpenAPI 中的内部 `/claim/receipt` operation 重放原 key；旧 Server 不发布 capability、也不存在该 route，不能把请求误当成普通 Claim。已有且仍 current 的 receipt 可恢复，receipt miss 原子返回 `CLAIM_RECEIPT_NOT_FOUND` 而绝不创建 execution；definitive miss 或 rolling fleet 中 receipt route 的 404 会保留原 key，后续 receipt replay 在新的 scheduling read 中排到全部 fresh-admitted work 之后，避免该 journal 饿死其他工作。任何可创建 authority 的普通 Claim 仍必须等待该 Step 出现在完整 current admission 中。Dispatcher 还将 headers 与 body 一起用于候选过滤、Stop/approval/Resume 后旧 checkpoint 归档和同 poll attention。全部 scheduling headers 缺失表示滚动升级中的旧 Server：保留已验证 detail 供 recovery 使用、告警并 fail closed fresh claims；部分缺失或 malformed 仍是协议错误。Truncated quarantine count 只可由 sorted sample cutoff 之后的 eligible/abandoned Steps 解释；cutoff 之前或相等的未采样 eligible Steps 必须计入 unclaimed，candidate quarantine 和余下的 abandoned quarantine 都必须精确落入各自 post-cutoff 容量。Fresh Execute 对 incomplete sample 一律 fail closed；只有 complete sample 的 unclaimed work 才 suppress attention，generic project log reset 不清除 `needs_reconciliation` 或 `scheduling_metadata_unavailable`；valid scheduling read 清除后者，Project deletion 清除两者。不存在 acknowledged P 字段。Relevant event 精确为 `goal.created`、`goal.updated`、`step.finished`、`step.retry_declined`、`decision.released`、`decision.expired`、`decision.continue_required`。Goal PATCH 只在 description/priority 语义变化时记录 `goal.updated`；PlanDelta 直接写图且不记录 operator Goal event。`decision.claimed/applied/incomplete/cancelled`、其他 planning CRUD、Artifact/telemetry/replay 与 Execute release/expiry 的 `execution.*` event 均不触发 Decision；不得把原始 E 不等式当作调度条件。Execute release/expiry 仍保留 quarantine，协议不自动重放 uncertain effect 或创建替代 claim/Fact。Network-denied focused protocol/scheduler/automation/runtime-event/recovery 验证为 `259 passed`；full `cairn/tests` 为 `833 passed` 加保留的 parser/oracle known failure `1 failed`, `0 skipped`；changed Python compile/diff/clean checks 通过。GPT-6.2 Sol final closure review 将该 bounded Goal wakeup/reconciliation slice 判定为 `accepted`。

Decide lease 不是 Fact，也不是 Step，只是并发协调状态。它的作用是避免同一个项目里多个 Worker 同时做全局判断、重复创建 Step 或重复完成 Goal。Decide 租约存在期间，Dispatcher 不会从同一快照启动新的 Execute 认领。

## 任务语义

Rabbit Dispatcher 会把项目状态转成两类任务：

| 任务 | 使用场景 | 期望输出 |
| --- | --- | --- |
| `decide` | 项目初始、图谱变化或开放 Step 耗尽时，串行决策 | complete、steps / step_updates / sub_goals 或 noop |
| `execute` | 已有未认领 Step 时，并行执行 | 一个结论 Fact 描述和可选 Finding |

`execute` 超时或输出解析失败时，可以在同一会话进入 `execute_conclude` 收尾阶段，尽量把已确认信息收敛成 Fact。

旧配置中的 `bootstrap` / `reason` / `explore` 任务名会在配置加载时自动映射为 `decide` / `execute`。

这些任务是 Dispatcher 和 Worker 之间的约定，不改变 Server 协议本身。

## API 分组

Rabbit Server 提供以下接口分组：

- Auth：注册、登录、退出、当前用户、修改密码。
- Projects：项目创建、列表、详情、状态变更、完成和重开。
- Facts / Steps / Goals / Findings / Hints：图数据写入和协作控制；S2a 包含 execution-fenced live Fact publish 与 existing-Fact finish。
- Export：导出项目图快照，供 Worker Prompt 使用。
- Vulnerabilities：漏洞提取、过滤、统计和导出。
- Workers：Worker 状态和任务历史。
- Templates：内置模板和自定义模板。
- Timeline：项目攻击过程时间线。
- Settings：心跳超时等全局配置。

## 安全边界

Rabbit 的浏览器端使用服务端 Session 和 HTTP-only Cookie。受保护接口需要有效 Session；Dispatcher 这类机器客户端可以使用内部 Token 走服务间认证。

本地开发时，如果使用 `http://127.0.0.1`，Cookie 会按本地 HTTP 规则设置；生产部署应使用 HTTPS。

## 写入约束

- 空字符串、纯空白标题、空 Fact id 会被拒绝。
- 已完成的 Step 不允许再次修改。
- stopped/completed 项目不接受新的探索写入。
- Hint 可以在 stopped/completed 状态继续补充，用于后续恢复或复盘。
- 删除项目会级联清理该项目的事实、意图、提示和漏洞结果。

## 设计原则

Rabbit 协议坚持三条原则：

1. 事实和动作分离：Fact 描述确认结果，Step 描述探索行为。
2. 发现和结论分离：Finding 是 Execute 的原生输出，漏洞视图只做投影，不发明发现。
3. 协作和推理分离：Server 维护一致性，Worker 执行判断和推理。
4. 结果和过程同等重要：最终报告必须能回到图上解释它是如何产生的。

## Linux local cleanup evidence and historical recovery

New Linux local attempts run below one external `PR_SET_CHILD_SUBREAPER` helper per
attempt. The target is not released until its attempt journal is durable and final
admission succeeds. `cleanup_confirmed` is emitted only when every referenced attempt
has a matching, strict, fsynced helper record proving root reap, `ECHILD`, and an empty
direct-child list. PID or process-group absence, helper exit, and pipe EOF are not
cleanup proof. Pipe drain remains an independent transport observation. Windows keeps
the existing `windows-job-object-v1` Job Object proof; macOS and legacy Linux records
remain unconfirmed. A hard `SIGKILL` of the sole unprivileged per-attempt subreaper
before proof publication leaves cleanup unknown. Resume stays blocked, and only the
explicit post-reboot recovery procedure below can resolve the historical blocker.
The protocol does not infer cleanup from the helper's disappearance.

The completion marker is published only after the complete record's rename and
its directory fsync succeed. A matching marker is therefore a witness to that
successful fsync, even if the helper dies after publishing the marker but before
its final directory fsync. The final fsync makes the marker itself durable; a
reported failure removes the proof. A live dispatcher also requires the helper's
completion notification and exit before accepting the record.

The local backend trusts workers running under the dispatcher OS identity not to
tamper with user-owned journals or supervision files. Private permissions protect
against other OS users, not against a worker sharing that identity. For isolation
from adversarial workers, use a container boundary or a different OS identity.
Helper `SIGKILL` does not kill or reap its descendants; the dispatcher withholds
proof under that failure and does not treat it as successful cleanup.

A stopped deployment may inventory historical blockers with
`cairn recover-linux-cleanup scan --db-path PATH`. The scan is read-only. One legacy
execution may be resolved only after an actual Linux host reboot with
`cairn recover-linux-cleanup attest`, an explicit execution/project/operator,
idempotency key, note, observed boot ID, and `--confirm-host-boundary`. The transaction
keeps `executions.cleanup_confirmed=0` and appends `cleanup.recovery_attested` with a
`linux_host_reboot` basis. Lifecycle and retry approval consult that exact event separately.
It never claims reaping or a supervisor, never changes
`reconciliation_required`, and never retries, resumes, applies, commits, or replays a
provider action. Every historical blocker must be handled separately.
