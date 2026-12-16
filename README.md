# model-relay — 轻量模型中转代理（Go）

对多个模型配置（供应商 + 地址 + 密钥 + 一组等价模型）进行统一管理、自动代理路由、故障自动切换的中转网关。以 one-api / gpt-load 的成熟架构为参考做的精简实现（调研见 [research/调研报告-开源方案对比.md](research/调研报告-开源方案对比.md)），与 chess 项目 `server/pkg/llm` 的 Provider 概念一一对应。

## 特性

- **模型配置管理**：openai / anthropic / local / custom 四种 provider（与 chess 项目一致），支持 priority（优先级）、weight（同层负载均衡权重）、aliases（对外别名）、per-channel 超时
- **自动路由**：按请求的 `model` 字段精确匹配 model_name/别名 → 按 priority 分层、层内加权随机 → 候选序列
- **故障自动切换**：超时/连接失败/429/5xx/401/403/404 自动换下一个候选；连续失败达阈值熔断（open），冷却后放行单个探测请求（half-open），成功自动恢复并记档
- **双协议入口 + 跨协议互转**：
  - `POST /v1/chat/completions`（OpenAI 格式）、`POST /v1/messages`（Anthropic 格式）
  - 同协议请求**原样透传**（完整支持全部字段）；跨协议走**文本对话 + tools 函数调用转换**（system/messages/tool_calls/usage/流式事件互转），图片等多模态内容不互转
  - 流式 SSE 原样透传或逐事件转换，并从流中嗅探 usage 记账
- **模型池隔离**：渠道与令牌可归属不同「模型池」，默认池兼容全部历史数据；令牌只能路由到所属池内的渠道，多业务/多租户共享同一实例而互不串源
- **OpenAI Responses（Codex 直连）**：`POST /v1/responses` 支持非流式与流式（`response.created → … → response.completed` 事件序列），可路由到 chat/messages 上游；`GET /v1/models/{model}` 返回 Codex 探测所需的上下文窗口/输出上限元数据（未知模型 404）；`GET /v1/responses` 立即 405 让 Codex 回落 HTTPS
- **按模型容量登记**：模型配置可按模型登记上下文窗口/最大输出（`model_capacities`），渠道级 `context_window` 兜底；Codex 元数据端点与状态页使用
- **API Token 管理**：`sk-relay-…` 令牌，仅存 sha256 哈希（明文只返回一次），支持启停、过期时间、可用模型限制、所属模型池
- **记录与统计**：每次请求一条 request log（请求模型/实际模型/模型配置/状态/耗时/tokens/重试次数/令牌/会话），每次上游失败与熔断状态变迁一条 failure log；按天自动清理（默认保留 30 天）。用量统计按「本地日 × 令牌 × 渠道 × 模型」实时累加，支持模型/令牌/渠道/池多维下钻与按小时请求曲线；存储去重统计支持后台增量估算并持久化快照，重启不丢失
- **统计曲线页面**：管理台「日志 → 分时请求量 / 请求失败趋势」按池展示请求量、失败量曲线（24h/3d/7d 可选，双轴、悬停数值）；「运行状态 → 模型池」附近 24h 各池请求数/失败数曲线。图表为自绘 SVG，不引入第三方图表库
- **自动注入标签识别**：识别 chagent / DeepSeek Harness / Codex / Claude Code 以 user 角色注入的默认上下文（`<goal_round>`、`<task_round>`、`<environment_context>`、`<command-name>`、IDE 上下文等），不参与会话命名与用户轮次统计；goal/task 轮次用 Objective/目标作为会话名兜底。清单见 [docs/injected-prompt-tags.md](docs/injected-prompt-tags.md)
- **会话标题自动关联**：捕获 dsh 等调用方自动发起的"会话标题生成"请求，把模型生成的标题关联回其所属会话并回填为该会话全部记录行的会话名（`session_titles` 表记录标题及其会话归属）；支持标题先到/后到两种时序与启动时历史回填
- **模型源动态健康度**：认证/限费/限流失败临时降低模型源优先级（成功一次恢复）；402/420 限费的源在本次请求内不再重试，全部候选限费立即返回；认证/限费/限流失败不消耗换源重试预算，5xx/超时等仍受 `max_attempts` 保护
- **内容去重 + 压缩存储**：请求 4 段内容按内容定义分块（CDC）切成数据单元，sha256 寻址全局只存一份并 zstd 压缩（实测 9.7x，压缩收益不足时自动回退原文）；不同请求的前置序列共享同一前缀链（`seq_nodes` 前缀树，清单节点复用率 90.4%），同一段历史不重复存储。读取按链重组并透明解压，字节级还原，接口与管理台展示不变。生产实测：逻辑体积 16.65GB → 单元存储 ~116MB，整库 1.23GiB → ~170MB（−87%）
- **零重依赖**：纯 Go 标准库 + modernc.org/sqlite（无 CGO），单二进制，SQLite 存储

## 快速开始

```bash
cd model-relay
./build.sh            # 编译：管理台前端（esbuild）+ Go 单二进制；--skip-webui 跳过前端
./start.sh            # 后台启动（二进制缺失或源码更新时自动先编译）
# 首次启动会生成 ./data/admin.key（管理端 Bearer Key）

./start.sh status     # 状态；另有 stop（优雅停止）/ restart / logs（跟日志）/ fg（前台）
./start.sh stop
# 默认 --listen :8397 监听所有网卡（局域网可见可用，启动时打印本机/局域网地址）；
# 仅本机可用: ARGS="--listen 127.0.0.1:8397" ./start.sh
# macOS 开启应用防火墙时需放行 relay（启动脚本检测后会提示放行命令）
```

不用脚本时的手动等价命令：

```bash
go build -o relay ./cmd/relay
./relay --listen 127.0.0.1:8397 --data-dir ./data
```

启动时会**自动扫描 `~/.claude/settings*.json`**（含 `settings_me.json` 等Profile 文件），
把其中每一条 `ANTHROPIC_BASE_URL` + `ANTHROPIC_AUTH_TOKEN` + `model` 配置导入为一个 anthropic 模型配置：
- 主 `settings.json` → 配置 `claude`（priority 10）；`settings_X.json` → 配置 `claude-X`（priority 5）
- `model: "opus[1m]"` 自动清洗为上游模型 `opus`，并把原始写法 `opus[1m]` 记为别名
- 导入幂等（同名配置原地更新）；手动触发：管理台按钮或 `POST /admin/import/claude`
- 关闭自动导入：`--no-claude-import`；自定义目录：`--claude-dir <path>`

管理台（TypeScript 单页应用，构建产物已嵌入二进制）：

```
http://127.0.0.1:8397/admin/ui
```

功能：模型配置管理（增删改/启停/连通性测试/一键导入 ~/.claude）、令牌签发与吊销、
请求日志与故障记录查询（日期筛选 + 分页显示总数）、模型配置成功率统计与熔断状态。打开后输入 admin key 即可。
改前端源码后重新构建：`./build.sh`（前端无改动可 `./build.sh --skip-webui`）。

```bash
ADMIN_KEY=$(cat data/admin.key)
BASE=http://127.0.0.1:8397

# 1. 签发一个对外 token（secret 只显示这一次）
curl -s -X POST $BASE/admin/tokens -H "Authorization: Bearer $ADMIN_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"chess-server"}'
# → {"token":{…},"secret":"sk-relay-xxxx"}

# 2. 手工录入模型配置（~/.claude 已自动导入 anthropic 配置，这里补充 OpenAI 兼容示例）
curl -s -X POST $BASE/admin/channels -H "Authorization: Bearer $ADMIN_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"deepseek","provider":"custom","model_name":"deepseek-chat","endpoint":"https://api.deepseek.com/v1","api_key":"sk-…","priority":10,"aliases":["chat"]}'

curl -s -X POST $BASE/admin/channels -H "Authorization: Bearer $ADMIN_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"ollama","provider":"local","model_name":"qwen2.5:7b","endpoint":"http://127.0.0.1:11434/v1","priority":0}'

# 3. 对外调用（OpenAI 客户端）
curl -s $BASE/v1/chat/completions -H "Authorization: Bearer sk-relay-xxxx" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","messages":[{"role":"user","content":"你好"}]}'

# 4. 对外调用（Anthropic 客户端，model 用别名 chat，可路由到任意协议上游）
curl -s $BASE/v1/messages -H "Authorization: Bearer sk-relay-xxxx" \
  -H 'Content-Type: application/json' \
  -d '{"model":"chat","max_tokens":1024,"messages":[{"role":"user","content":"你好"}]}'
```

### 让 Claude Code 走本中转（可选）

把 `~/.claude/settings.json` 的 env 改为指向 relay，即可让 Claude Code 的请求
经过中转（享受多配置切换与记录）：

```json
{
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:8397",
    "ANTHROPIC_AUTH_TOKEN": "sk-relay-xxxx"
  }
}
```

注意：先在管理台确认导入的模型配置仍然指向原上游（relay 导入后，Claude Code 原配置
里那份上游地址/令牌已保存在模型配置中，settings.json 再改指向 relay 不会影响模型配置）。

## 配置

优先级：CLI 参数 > 环境变量 > `--config` JSON 文件 > 默认值。

| 项 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `--listen` | `RELAY_LISTEN` | `127.0.0.1:8397` | 监听地址 |
| `--data-dir` | `RELAY_DATA_DIR` | `./data` | SQLite/admin.key 存放目录 |
| `--admin-key` | `RELAY_ADMIN_KEY` | 自动生成到 `data/admin.key` | 管理 API Bearer Key |
| `--claude-dir` | `RELAY_CLAUDE_DIR` | `~/.claude` | Claude Code 配置目录（自动导入扫描位置） |
| `--no-claude-import` | — | 关闭 | 禁用 ~/.claude 模型配置自动导入 |
| `--config` | `RELAY_CONFIG` | — | JSON 配置文件路径 |
| max_attempts | — | 3 | 单请求最多尝试的配置数 |
| breaker_threshold | — | 3 | 连续可重试失败 N 次后熔断（**配置×模型独立计数**） |
| breaker_cooldown_sec | — | 30 | 熔断冷却秒数（此后放行半开探测） |
| upstream_timeout_sec | — | 120 | 非流式配置等待上游响应头的上限（生成期间零字节可观测，这是唯一防线，宜长）；流式等头与数据间隔改由 idle 判定 |
| upstream_idle_timeout_sec | — | 30 | 空闲超时：响应开始后任意两段数据的最大间隔（也是流式等响应头的上限）。可检测的"无输出"按此快速判定；**上游持续输出则无总时长限制** |
| initial_concurrency | — | 2 | 模型配置×模型并发槽初始上限（自适应学习起点；所有令牌共享） |
| max_concurrency | — | 16 | 模型配置×模型并发上限自适应封顶 |
| queue_wait_sec | — | 65 | 全部候选模型配置并发满载/TPM 配额用尽时排队等待槽位的秒数（覆盖分钟级配额窗口；超时返回 429 congested，未触达上游）；0=不排队，立即返回可操作结果。多连接并行任务建议保持 >0，否则超出瞬时容量的请求会批量拿到 429 |
| rate_limit_cooldown_sec | — | 5 | 上游 429 后该配置×模型的冷却秒数（冷却期把请求让给空闲配置） |
| spend_limit_cooldown_sec | — | 120 | 限费（402/420 额度用尽）后的槽位冷却秒数（2 分钟）：402 多为当日额度限制，冷却期内该源不接新请求，只冷却不熔断；0=跟随 rate_limit_cooldown_sec。上游原始错误始终原样透传 |
| default_tpm | — | 3 | 渠道未配置 `tpm_limit` 时的自动 TPM 起始值：运行中按成功/429 自适应升降，硬上限 `max_concurrency*4`；0=全部不限 |
| scheduler_recent_sec | — | 3600 | 并发调度页默认只展示最近 N 秒有请求的槽位；0=展示全部 |
| log_retention_days | — | 30 | 日志保留天数（0=永久） |
| auto_import_claude | — | true | 启动时导入 ~/.claude（JSON 配置项） |
| claude_dir | — | ~/.claude | 同 --claude-dir（JSON 配置项） |

config.json 示例见 [config.example.json](config.example.json)。

## API 一览

### 数据面（用 `sk-relay-…` 鉴权，`Authorization: Bearer` 或 `x-api-key`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/v1/chat/completions` | OpenAI 格式，支持 `stream` |
| POST | `/v1/messages` | Anthropic 格式，支持 `stream` |
| POST | `/v1/responses` | OpenAI Responses / Codex 直连，支持 `stream`；上游可为 chat 或 messages |
| GET | `/v1/responses` | 返回 405（WebSocket 探测回落 HTTPS） |
| GET | `/v1/models` | 当前可用的模型名（含别名） |
| GET | `/v1/models/{model}` | Codex 需要的单模型元数据（上下文窗口/最大输出/工具支持等）；未知模型 404 |
| GET | `/healthz` | 存活检查 |

### 管理面（用 admin key 鉴权）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET/POST | `/admin/pools` | 列出 / 新建模型池（默认池不可删除；仍被渠道/令牌引用的池拒绝删除） |
| GET/PUT/DELETE | `/admin/pools/{id}` | 查看 / 改名 / 删除模型池 |
| GET/POST | `/admin/channels[?pool_id=]` | 列出（可按池筛选）/ 新建模型配置（同 API 密钥去重，重复返回 409） |
| GET/PUT/DELETE | `/admin/channels/{id}` | 查看 / 更新 / 删除（PUT 中 `api_key` 省略=保留，`"-"`=清除） |
| POST | `/admin/channels/{id}/test` | 用一条 `ping` 请求实测模型配置连通性 |
| GET/POST | `/admin/tokens[?pool_id=]` | 列出（可按池筛选）/ 签发令牌（可绑定模型池） |
| PUT/DELETE | `/admin/tokens/{id}` | 更新（名称/模型限制/过期/启停）/ 吊销 |
| GET | `/admin/logs/requests?limit=&offset=&model=&status=&token_id=&session_id=&date=` | 请求记录，分页返回 `{logs, total}`（total=过滤后总数；列表不含内容；`date=YYYY-MM-DD` 只看当天，管理台有日期选择器与"今天"快捷键） |
| DELETE | `/admin/logs/requests` | 清空全部请求日志（管理台"清空记录"按钮同款） |
| DELETE | `/admin/logs/failures` | 清空全部故障日志 |
| GET | `/admin/logs/requests/{id}` | 单条调用记录详情：完整存有 客户端请求 / 发往上游的请求 / 上游原始响应 / 客户端响应 四段内容（不截断；流式为原样 SSE 流），内容按数据单元去重 + zstd 压缩存储、前置序列共享前缀链，读取时重组并解压还原，管理台"详情"弹窗展示并可一键复制 |
| GET | `/admin/logs/failures?limit=&offset=&channel_id=` | 故障记录，分页返回 `{failures, total}`（total=过滤后总数） |
| GET | `/admin/stats?hours=24&pool_id=` | 按模型配置聚合成功率/均值耗时（含池维度，缓存 15s） |
| GET | `/admin/stats/tokens?date=&from=&to=&model=&pool_id=` | 用量下钻（模型/令牌/渠道/池/按日，本地日口径） |
| GET | `/admin/stats/timeseries?hours=24&pool_id=` | 按小时请求曲线（池维度） |
| GET | `/admin/stats/storage` | 存储去重指标（后台增量统计 + 快照持久化，`loading` 表示刷新中） |
| GET | `/admin/breakers` | 当前熔断器状态快照（配置×模型维度，含 model 字段） |
| GET | `/admin/scheduler` | 并发调度快照：每配置×模型的 状态/在途/上限/成功/失败/限流/自动 TPM/健康降权/最近请求 计数 + 排队数 + 调度配置；无流量时也补齐配置槽位 |
| GET | `/admin/pools/status?hours=24` | 池维度实时状态（渠道数/槽位/在途/容量/近 24h 成功失败/平均耗时） |
| POST | `/admin/import/claude[?dir=…]` | 扫描 ~/.claude/settings*.json 导入/更新模型配置 |
| GET | `/admin/ui` | 管理台（TypeScript SPA，内嵌于二进制） |

## 路由、并发调度与故障切换

1. 候选 = 已启用且 `models` 列表（或 `aliases`）命中所请求 `model` 的模型配置。**同一配置内的模型彼此等价**（不存在主模型/上游模型之分）：命中 models 时模型名原样透传，命中别名时统一映射到该配置的首个模型
2. 按 `priority` 从高到低分层；同层内按 `weight` 加权随机排序（负载均衡）
3. **并发调度（整配置生效，所有令牌共享）**：候选按 配置×模型 负载状态重排——空闲（在途 0）配置优先承接；请求需占用对应配置×模型的并发槽（同一配置不同模型是不同槽位，互不影响）；满载/限流冷却的候选跳过；全部候选满载时排队等待（`queue_wait_sec`），槽位释放即唤醒，超时返回 429 congested（未触达上游）。
   注意：并发槽与 TPM 配额都是**配置×模型维度、对整个模型配置生效**——由该配置该模型的所有 API 令牌（调用方）共享，**令牌数量再多也不会放大额度**；同一模型配置的不同模型各自独立计量（`tpm_limit`/AIMD 上限单独学习）
4. 并发上限自适应学习（AIMD）：429 → 该槽位上限 -1（下限 1）并冷却 `rate_limit_cooldown_sec`；成功且需求曾达上限 → 上限 +1（封顶 `max_concurrency`，升限防抖 10s、429 后 30s 内不升）
5. 依次尝试（受 `max_attempts` 限制）；熔断打开的 配置×模型 跳过（冷却期满允许一个探测请求）
6. 可重试错误：超时、连接失败、429、402/420、5xx、401/403、404；`400/422` 视为客户端错误立即返回
   - 限流按上游**返回文案**细分：**云端限流** `rate_limited_cloud`（文案含"云端供应商/云端报错信息/cloud provider"等云厂商配额标记）与**网关限流** `rate_limited_channel`（如 `Rate limit exceeded`，中转/网关自身限流）；两者处理一致（冷却 + 并发降限），仅分类不同便于排查
7. **熔断只针对 token 失效（401/403）**：这是唯一"模型配置真实不可用"（必须换密钥/修配置）。限流（429）、限费（402/420）、超时/连接失败/5xx/404 都属于"暂时不可用、会自动或外部恢复"，只做冷却与指数退避（2s→30s，成功清零），绝不熔断——否则多用户并发时多配置会被逐个打成不可用，反而放大故障
7. **上游报错原样透传**：全部候选失败时，把最后一个上游的真实状态码、Content-Type 与完整错误响应体原样返回给调用方（429 附带 Retry-After），外部可直接看到模型配置的具体报错原因；故障日志的"上游模型"记录实际发送的模型 id（多模型配置不再错记为首个模型）

**token 统计口径**：请求日志的"入"为输入总量（未缓存输入 + 缓存读取 + 缓存新建，
与计费口径一致）；详情弹窗展示明细（缓存读取命中 / 缓存新建写入 / 输出 / 总计）。
上游 usage 兼容三种形态：标准 anthropic（message_start 带值）、部分代理
（真实值在 message_delta）、OpenAI（末尾 usage 块，prompt_tokens_details.cached_tokens）。
跨协议时按各自语义互转（anthropic input 不含缓存 ↔ openai prompt 含缓存）。

**会话标题自动关联**：dsh 等调用方会为每个会话单独发一条标题生成请求
（system 提示 "Create a concise title for an AI coding-assistant session…"，
user 消息携带该会话人类消息的 JSON 数组）。中继识别这类请求后：

1. 从响应中提取生成的标题（非流式 JSON 与流式 SSE 均支持）；
2. 在同调用方近期会话中按"携带消息 ↔ 会话请求体"文本匹配定位目标会话
   （每会话查最新+最早两个请求，覆盖标题先到/后到两种时序）；
3. 命中即建立 `session_titles` 关联记录，并把标题回填为该会话全部
   请求行的会话名（优先于首条消息摘要）；未命中则入待关联队列，等
   后续请求到达时再匹配（48 小时超时）；
   同一会话后续新的标题生成请求会**覆盖旧标题**：全部会话行与
   SessionTitle 更新为最新标题（旧标题行保留在表中作审计，读取永远取
   最新）；
4. 标题请求行自身改名为「标题生成：…」，区别于真实会话；
5. 启动时自动回填历史（幂等，schema_meta 标记 session_titles_v1）。

**全量存储**：上游返回内容完整入库，不做筛选截断——成功流式逐帧 Tee 捕获、
失败响应体（如 401 错误 JSON）同时写入请求日志与故障日志的 upstream_body。
内容按「CDC 单元去重 + zstd 压缩 + 前置序列前缀共享」存储，读取时字节级还原。

**跨协议工具调用**：OpenAI 客户端（tools/tool_calls/tool 消息）↔ Anthropic 上游
（tools/tool_use/tool_result）双向自动转换，流式与非流式均支持；反向同理。
强制指定工具（tool_choice）一并映射。图像等非文本内容仍返回 400。
5. 流式请求在**首字节发出前**仍可切换配置；流中断记 `stream_error`，客户端主动断开记 `client_canceled`（不计入熔断）
6. 熔断恢复、探测失败、每次上游失败均写入 failure_logs

## 与 chess 项目对接

- chess `server/pkg/llm` 的 Provider → 模型配置 provider 映射：`openai`/`custom`/`local` 走 OpenAI 兼容上游，`anthropic` 走 Anthropic 上游，字段一一对应（model_name/endpoint/api_key/priority/enabled）
- chess 服务端只需把 OpenAI 适配器的 `endpoint` 指向中转（如 `http://127.0.0.1:8397/v1`）、`api_key` 填 relay 签发的 `sk-relay-…`，即可获得故障切换与记录能力，代码零改动
- 上游密钥只保存在 relay 的 SQLite 中，业务库不再持有

## 目录结构（统一代码包）

本仓库同时是单机版二进制与 chess/server 内嵌版的**唯一代码源**：
server 以 Go module 依赖方式引用本仓库的公共包（module
`github.com/rlds/model-relay`），不再复制 relay 代码。

```
model-relay/
├── cmd/relay/            # 单机版入口（SQLite + 本地调度 + 内嵌管理台 + ~/.claude 导入）
├── cmd/modelrelay-schema/# MySQL schema 迁移/检查命令（server 部署使用）
├── relay/                # 统一门面：Options/StateMode/Service/DataHandler/AdminHandler/ServeAdmin
├── state/                # 调度/熔断状态后端接口（Local / MySQL Shared 二选一）
├── api/                  # HTTP：数据面 + 管理面 + 单机版导入接口
├── gateway/              # 路由、调度、熔断、转发编排、流式泵（两端共用）
├── store/                # 统一存储：SQLite / MySQL 双方言 + 内容去重/压缩 + 会话标题 + 共享状态原子操作
├── schema/               # MySQL DDL/版本检查 + SQLite 建表迁移
├── wire/                 # OpenAI↔Anthropic 协议转换与 SSE
├── config/               # 单机版配置装载（flag/env/file）
├── claudecfg/            # ~/.claude settings*.json 解析与导入候选（单机版专用）
├── webui/                # 管理台源码 + 构建产物（TypeScript + esbuild）
├── platform/httpclient/  # 上游 HTTP 客户端工厂（连接复用/超时口径）
├── build.sh              # 编译脚本（前端 + Go）
├── start.sh              # 启动脚本（start/fg/stop/restart/status/logs，按需自动编译）
├── config.example.json
└── README.md
```

### 状态模式（单一状态源）

- 单机版：`relay.Options{StateMode: relay.StateLocal}`，调度/熔断全部在进程内；
- server 多实例：`StateMode: relay.StateShared`，`*store.Store` 作为
  `state.Shared` 注入 Gateway，并发槽/AIMD/冷却/熔断/分钟配额通过 MySQL
  共享表跨实例协调；
- **禁止**两种模式同时启用（旧 server 版“本地内存 + 共享状态”叠加已移除）。

## 测试

```bash
go test ./...      # 单元测试 + 端到端测试（mock 上游覆盖路由/调度/切换/熔断/双协议/流式/鉴权/错误透传）
go vet ./...
```

## 已知边界

- 跨协议转换支持文本对话与 `tools` 函数调用；图片等多模态字段不互转（同协议透传不受影响）
- 流式响应中继不做断流重试（业界网关一致行为），仅记录
- 单机版并发调度与熔断为单进程内存态（重启后重新学习）；多实例部署使用
  `StateMode=StateShared`（MySQL 共享状态，由 chess/server 装配）
- 统一包不再执行旧版 SQLite 的 request_units/request_body 存量数据迁移
  （业务表结构与统计保留）；从旧版本升级前请备份 `data/` 目录
- 管理台 UI 仍为迁移前功能集：模型池、模型容量、池状态/时序、Responses 调试等新能力目前通过管理 API 使用
