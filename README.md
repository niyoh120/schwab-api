# schwab-api

独立的 Schwab Trader API 数据服务（FastAPI）：统一对外提供 Schwab 市场数据 REST 接口（OpenBB 风格路由），内置 OAuth 授权单页 UI 与 refresh token 轮换感知定时保活。本服务是 `SCHWAB_*` 凭据与 token 的**唯一持有者**，其他服务一律通过 HTTP 访问。

## 为什么要独立服务

- **schwabdev 4.x 的刷新策略在 Schwab 的空闲窗口模型下必然失败**：实测（2026-09）Schwab 的 refresh token 存在 ≈ access_token TTL（~30min）的空闲窗口——距上次刷新超过窗口后再用，token 端点直接 400 `invalid_grant`（整条链作废，只能重新授权）；而 schwabdev 的按需刷新只在 access token 过期后才发起，必然落在窗口外。其 `refresh_token_issued` 记账也停留在首次授权时刻。本服务内置高频保活循环（默认 0.4h，上限 0.4h），用 `refresh_token` grant 把双 issued 时间戳重置为 now，让刷新始终落在窗口内。
- **无头容器无法走 schwabdev 内置授权流**：无 token 时 schwabdev 会弹浏览器+stdin 阻塞等待。本服务自实现 authorization_code 交换并写库，通过 Web UI 完成授权；`schwabdev.Client` 只在 token 就绪后 lazy 构造，且注入 `call_on_auth` 阻断任何交互式授权路径。
- **凭据单点持有**：token 存本服务独占的 sqlite（schema 与 schwabdev 4.x 完全兼容，表 `schwabdev` 8 列单行，可选 Fernet 加密），避免凭据散落多个进程。

## Schwab App 申请（一次性）

1. 到 [developer.schwabapi.com](https://developer.schwabapi.com) 注册并创建 App。
2. Callback URL 填 `https://127.0.0.1`（https、无尾斜杠，与本服务 `SCHWAB_CALLBACK_URL` 完全一致）。
3. 同时勾选 **Market Data Production** 与 **Accounts and Trading Production** 产品。
4. 等 App 状态变为 **Ready For Use**，记下 App key（`SCHWAB_APP_KEY`）与 App secret（`SCHWAB_APP_SECRET`）。

## 快速开始

```bash
# 本地运行（默认 127.0.0.1:8010）
export SCHWAB_APP_KEY=... SCHWAB_APP_SECRET=...
mise run dev

# 或 Docker
mise run docker-build
```

打开 `http://127.0.0.1:8010/` 完成授权，两种方式任选：

**方式 A：浏览器自动回调（有 https 域名/证书时推荐）**

1. Schwab App 注册的 Callback URL 填 `https://<你的域名>/api/v1/auth/redirect`（https、与配置完全一致）；
2. `SCHWAB_CALLBACK_URL=https://<你的域名>/api/v1/auth/redirect`；
3. 反向代理把该路径转发到 `127.0.0.1:8010`；
4. UI 点登录 → Schwab 登录同意后浏览器直接落在本服务端点，自动完成交换并显示结果。

注意：修改已处于 Ready For Use 的 App 的回调地址通常会触发重新审核，填一次就要填对。

**方式 B：手动粘贴（无公网/无域名，零依赖）**

OAuth code 落在浏览器地址栏，走人工复制，无需任何公网入口：

1. UI 点"打开 Schwab 登录页"→ 新窗口登录并同意；
2. 浏览器跳转到打不开的 `https://127.0.0.1/?code=...`（正常现象），复制地址栏完整 URL；
3. 30 秒内粘贴回页面并提交——authorization code 有效期仅 30 秒。

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `SCHWAB_APP_KEY` | 必填 | Schwab App key |
| `SCHWAB_APP_SECRET` | 必填 | Schwab App secret |
| `SCHWAB_CALLBACK_URL` | `https://127.0.0.1` | 必须与 App 注册的回调一致；https 开头、无尾斜杠 |
| `SCHWAB_TOKENS_DB` | `~/.schwabdev/tokens.db` | token sqlite 路径（容器内挂 `/data/tokens.db`） |
| `SCHWAB_TOKENS_ENCRYPTION` | 空 | 可选 Fernet key，token 落盘加密（`enc:` 前缀，与 schwabdev 兼容） |
| `SCHWAB_HOST` | `127.0.0.1` | 监听地址；容器内运行需设 `0.0.0.0`，对外暴露面由端口映射限制 |
| `SCHWAB_PORT` | `8010` | 监听端口 |
| `SCHWAB_API_KEY` | 空 | 可选；设置后 9 个数据接口、缓存清除接口与 2 个流式接口要求 `X-API-Key` 头，auth/status/health 豁免 |
| `SCHWAB_CACHE_DIR` | `<cwd>/cache` | K 线 DuckDB 缓存目录（相对路径按进程 CWD 解析为绝对路径，支持 `~`）；`SCHWAB_CACHE_MAX_MB=0` 时不开库 |
| `SCHWAB_CACHE_MAX_MB` | `1024` | 缓存大小上限（MB，按 candle 行数 × 每行估算 144 字节计）；`0` 完全禁用缓存（历史接口行为与从前完全一致）；负数/非数字启动即报错 |
| `SCHWAB_KEEPALIVE_INTERVAL_HOURS` | `0.4` | 保活轮换周期（小时）；上限 0.4，配置更长会在启动时报错（Schwab 拒绝空闲超过 ~30min 的 refresh token，实测 12h 周期首次轮换即 `invalid_grant`） |

## API

### 数据接口（透传 Schwab 原始 JSON）

| 端点 | 说明 |
|---|---|
| `GET /api/v1/equity/price/quote?symbols=&fields=&indicative=` | 实时/延时报价，symbols 逗号分隔 |
| `GET /api/v1/equity/price/historical?symbol=&interval=&start=&end=&extended=` | K 线；interval ∈ `1m 5m 10m 15m 30m 1d 1w 1M`；start/end 为 ISO 日期或日期时间（裸日期按 UTC 午夜，转 epoch ms）；完全封闭时段走本地 DuckDB 缓存（见下节），响应头 `X-Cache: HIT/PARTIAL/MISS/BYPASS` |
| `GET /api/v1/equity/search?symbol=&projection=` | 代码搜索（symbol-search / desc-search / …） |
| `GET /api/v1/equity/fundamental?symbol=` | 基本面（projection=fundamental） |
| `GET /api/v1/equity/cusip?cusip=` | CUSIP 查询 |
| `GET /api/v1/equity/movers?index=&sort=&frequency=` | 指数异动（仅盘中有效） |
| `GET /api/v1/options/chains?symbol=&contract_type=&dte=&range=&…` | 期权链；snake_case 自动映射 Schwab camelCase |
| `GET /api/v1/options/expirations?symbol=` | 期权到期日列表 |
| `GET /api/v1/market/hours?markets=&date=` | 开休市安排，markets 逗号分隔 |

未认证时数据接口返回 **503**；Schwab 侧错误原样透传状态码与 body；schwabdev 参数校验失败返回 422。

### 实时流接口（WebSocket 推送：SSE + WebSocket 双通道）

两条通道共用**一条**到 Schwab Streamer 的上游连接和一张引用计数订阅表：多个下游订阅同一 `(service, key)` 只向上游 ADD 一次，最后一个持有者离开才 UNSUBS；无人订阅时上游连接自动拆除，第一个订阅到来时再懒启动（未认证时同 REST 返回 503）。同一 `(service, key)` 向上游按所有持有者请求的字段并集订阅，某个持有者离开后按剩余持有者的并集重新 ADD 收窄，下游推帧时也按各连接自己的字段集裁剪。上游意外断开而仍有订阅时自动重连并重放订阅表。

| 端点 | 传输 | 订阅方式 | 适用 |
|---|---|---|---|
| `GET /api/v1/stream?service=&keys=&fields=` | SSE | query 参数，连接期固定 | 浏览器 `EventSource` 零代码、自动重连、穿透代理最稳 |
| `GET /api/v1/stream/ws` | WebSocket | 连接后发 JSON，可动态增删 | 需要运行时改订阅 / 多 service 的客户端 |

校验顺序：`X-API-Key`（401）→ query 参数（422）→ Schwab token 状态（503，同 REST）→ 建立事件流；所有可拒绝的错误都在 `text/event-stream` 响应头发出**之前**以 HTTP 状态码返回。

- `service` ∈ `LEVELONE_EQUITIES LEVELONE_OPTIONS LEVELONE_FUTURES LEVELONE_FUTURES_OPTIONS LEVELONE_FOREX NYSE_BOOK NASDAQ_BOOK OPTIONS_BOOK CHART_EQUITY CHART_FUTURES SCREENER_EQUITY SCREENER_OPTIONS ACCT_ACTIVITY TIMESCALE_EQUITY`；`keys` 逗号分隔（`ACCT_ACTIVITY` 省略 keys）；`fields` 逗号分隔字段 id，语义见 Schwab Streamer 文档（如 LEVELONE_EQUITIES `0`=symbol `1`=bid `2`=ask `3`=last）。
- SSE 首帧 `data: {"subscribed": {...}}` 回显订阅，之后每帧 `data:` 为一条 JSON；每 15s 发 `: ping` 注释行保活；响应带 `X-Accel-Buffering: no` 防代理缓冲。
- WebSocket 消息（客户端 → 服务）：`{"action":"sub","service":"LEVELONE_EQUITIES","keys":"AAPL,MSFT","fields":"0,1,2,3"}` / `{"action":"unsub","service":"LEVELONE_EQUITIES","keys":"AAPL"}`；非法请求回 `{"error": "..."}`，不断连。
- 两通道推给下游的帧格式完全相同：数据帧 `{"service", "command", "content": [ {key, ...字段} ]}`（只含该客户端订阅的 key，且只含其 fields 集合内的字段），订阅/登录回执为状态帧 `{"status": {service, command, requestid, content: {code, msg}}}`。真实 Schwab 流服务器的命令回执（LOGIN/ADD/UNSUBS/LOGOUT，`code: 0` 即成功）到达于报文顶层的 `response` 数组（`content` 为对象），hub 将其中每一条作为状态帧广播给所有连接；`data` 键承载行情数据与 SUBS 快照（快照命令同为 `SUBS`，故也以状态帧呈现）；`notify` 心跳帧被忽略（不派发、不报错）；异常帧形状仅记 debug 日志并跳过，不会使连接出错。
- 边界：每连接 ≤200 个 key；下游消费过慢（队列达到 1000 后再有一帧）会被断开（WS close code 4419），不拖累其他客户端；`X-API-Key` 错误的 WS 完成握手后以 close code 4401 拒绝。上游停止且仍有订阅时，按指数退避自动重连（1s 起翻倍，每次延迟在半步与整步之间取随机值，抖动后上限仍为 120s；稳定运行 ~90s 后重置；连续失败即使 token 仍缺失也会持续按梯子重试，token 恢复后自动接通），`GET /api/v1/status` 的 `stream` 字段暴露 `state`（`idle` 无人订阅 / `connecting` 建立中 / `connected` 流式传输中 / `backoff` 退避重连等待）与 `connected / listeners / subscriptions`。上游生命周期遵循 schwabdev 4.0.0 真实契约：`start()` 仅派发库任务并立即返回，库任务自行完成连接/LOGIN/订阅表重放与自带重连（服务端优雅关闭 close code 1000 或 streamer-info 不可用会让库任务结束；异常断连由库在同一实例上约 2s 后自行重连恢复，hub 无感知）；hub 等待该任务以区分"放弃"与"崩溃"，重启时在全新实例上重放聚合订阅表，关闭时先 LOGOUT（token 仍有效）再收尾任务。

```bash
# SSE
curl -N 'http://127.0.0.1:8010/api/v1/stream?service=LEVELONE_EQUITIES&keys=AAPL,MSFT&fields=0,1,2,3'

# WebSocket（python）
import json, websockets
async with websockets.connect('ws://127.0.0.1:8010/api/v1/stream/ws') as ws:
    await ws.send(json.dumps({'action': 'sub', 'service': 'ACCT_ACTIVITY', 'fields': '0,1,2,3'}))
    async for raw in ws:
        print(json.loads(raw))
```

### 运维接口（免 API key）

| 端点 | 说明 |
|---|---|
| `GET /healthz` | 进程存活即 200（重启解决不了未授权，去 UI 登录才是正解） |
| `GET /api/v1/status` | authenticated / token TTL / 保活 last_refresh / last_error |
| `POST /api/v1/auth/start?force=` | 返回 authorize URL；已有有效 token 时 409；响应含 auto_redirect 标志 |
| `POST /api/v1/auth/callback` | body `{"callback": "完整回调 URL 或原始 code"}`，交换失败透传 Schwab 错误 |
| `GET /api/v1/auth/redirect` | 浏览器自动回调落点（`?code=`），立即交换并返回结果页 |
| `DELETE /api/v1/cache?symbol=` | 手动清除 K 线缓存：带 `symbol` 只清该标的（大小写不敏感，含其全部 interval/extended 数据；**空字符串会 422 报错**，防止误清全部），省略参数则清空全部；返回 `{"deleted_days": N, "caching_enabled": true}`（删除的覆盖天数）。受与数据接口相同的 `X-API-Key` 门保护；缓存禁用时幂等 no-op，返回 `{"deleted_days": 0, "caching_enabled": false}` |

## K 线本地缓存（DuckDB）

`GET /api/v1/equity/price/historical` 在带 `start` 参数时，对**完全封闭的时段**启用本地 DuckDB 缓存（`<SCHWAB_CACHE_DIR>/candles.duckdb`）；未带 `start`（或 `SCHWAB_CACHE_MAX_MB=0`、缓存库打开失败）时行为与从前逐字节一致，响应无 `X-Cache` 头。

- **粒度**：(symbol 大写, interval, extended 三态 distinct——不传/true/false 各自独立)，美东（America/New_York）自然日。不同 key 之间永不共享缓存数据。
- **只缓存完全封闭的时段**：分钟线与日线只缓存「今天（NY）之前」的日期；weekly 不缓存当前周（自本周一起）；monthly 不缓存当前月（自本月 1 日起）。未封闭的尾部每次请求都实时拉取 Schwab，绝不落库。
- **响应合成**：缓存 + 补拉 + 实时尾段按 datetime 去重合并、升序排序、过滤到 `[start, end]`，仍保持 Schwab 原始 JSON 形状（`candles`/`symbol`/`empty`）。`X-Cache`：`HIT` 全部命中（同一 NY 日内重复请求零 Schwab 数据调用，仅拆股校验可能每日一次）、`MISS` 首次冷启动、`PARTIAL` 命中部分日期只补拉缺口、`BYPASS` 无可缓存区间 / 拆股校验失败 / 上游错误透传。
- **零成交日**（周末/节假日）也记为已覆盖，不重复补拉。
- **补拉分块**：分钟 interval 按连续日段分组、每段 ≤ 20 个自然日一次 Schwab 调用（40,000 根 candle 硬上限内）；任一 Schwab 调用失败则本次什么都不落库，错误按原有 `_proxy` 映射透传（422/502/上游状态码）。
- **LRU 淘汰**：缓存大小按 candle 行数 × 每行估算 144 字节计（含 OHLCV+时间戳+键列与 DuckDB 行开销的保守取整）；超过 `SCHWAB_CACHE_MAX_MB` 时按「最近访问」从最旧开始整行淘汰（键为 symbol+interval+extended+day，**绝不波及共享同一日期的其它键**），直到 ≤ 上限的 90%。命中缓存会刷新对应日期的访问时间；单次补拉本身超过整个上限时，本次新写入的行不会被立即淘汰（限制不可达时记 warning 并放行）。
- **拆股探测**：Schwab 历史K线为拆股复权（非分红复权）数据，一次拆股会重写该标的全部历史。标的首入缓存时记录最近一个完整封闭交易日的日线收盘价作锚点；之后每个 NY 日首次命中缓存前重取该日收盘比对（相对容差 1e-6），偏差即判定拆股——**清空该标的全部缓存**（所有 interval/extended）并重建锚点重新拉取；校验拉取失败则本次降级为纯透传（`X-Cache: BYPASS`），绝不误清。校验每标的每 NY 日至多一次。
- **并发**：单 DuckDB 连接 + 线程锁串行化；锁绝不跨越 Schwab 网络调用；插入幂等（ON CONFLICT），并发重复补拉安全。

## 保活机制

**空闲窗口模型（实测）**：refresh token 必须在距上次刷新 ≲30min（access token TTL）内再次使用，链才能保温；空闲超窗后整条链即刻作废（`400 invalid_grant`，网络层重试无效）。因此保活周期上限 0.4h（留 ~6min 给锁竞争与调度抖动），默认即 0.4h。

**7 天绝对死线（已确认）**：Schwab 客服回复与社区共识一致——refresh token 锚定最后一次完整登录，名义 7 天、实测可能提前，refresh_token grant 轮换无法延长。到期前必须人工重授权；`/api/v1/status` 的 `chain_expires_at` / `chain_remaining_seconds` 提供倒计时（基于服务记录的 `chain_started_at`，轮换不更新它），`chain_expiring_soon`（剩余 <2 天）供告警；`keepalive.chain_dead` 与 UI 红色徽标在链死亡时显式暴露。外部 cron 建议每天轮询一次 status，按 `chain_expiring_soon` / `chain_dead` 分级告警。

保活循环（asyncio 后台任务）每个周期检查一次：token 存在且距上次轮换 ≥ 周期时，在 sqlite `BEGIN EXCLUSIVE` 事务内完成"读最新 refresh token → POST token 端点 → 新 token + 双 issued=now 落库"。

- EXCLUSIVE + `busy_timeout=30s` 与 schwabdev 的自动刷新互斥，跨进程安全；schwabdev 侧在锁内先重读库，永远拿到最新轮换值。
- **`invalid_grant` → 链死亡，快速失败**：立即停止轮换（循环空转），`status.keepalive.chain_dead = true` + `last_error` 展示；重新授权成功后自动复位并恢复轮换。`POST /api/v1/auth/start` 在链死亡时跳过 409 门（本地时间戳看 token "活着"，但服务端已拒绝，必须放行重授权路径）。
- **超时不盲重试**：token POST 超时意味着服务端可能已完成轮换而响应丢失，旧 token 复用有风险——拉满一个完整周期再试；其余网络错误按 60s 指数退避（上限 1h）。
- 已知残余风险：POST 成功后、commit 前进程崩溃 → 新旧 refresh token 双双失效，需重新走 UI 授权。窗口极小，UI 重授权兜底。

## 限流与边界

- Schwab REST 全局限流 **120 req/min**（schwabdev 对 GET 内置 429/5xx 重试）。
- 期权链不设防时会触发 Schwab "Body buffer overflow"，大链（如 SPY）务必带 `dte`/`strike_count`/`range` 过滤。
- movers 仅盘中有效；指数报价需 `indicative=true`，且 Schwab 符号体系有差异（如 `$SPX.X`）。
- Streamer 订阅有配额（Schwab 文档：每连接约 5000 个 symbol 级订阅）；本服务按 `(service, key)` 去重后再向上游订阅，配额消耗只看去重后的数量。

## 数据质量评估

实测时间 2026-09-06（美东周日盘外，次日 Labor Day 休市），真实凭据端到端。

### K 线（pricehistory）

- **单次响应硬上限 40,000 根 candles**，超出从最早一侧静默截断：请求 90/180 天窗口均返回整 40,000 根。长窗口需自行用 `start` 分页。
- 分钟线 40,000 根 ≈ 33 个交易日（含盘前盘后）；30 天窗口实测 25,725 根。
- 日线深度 **≥25 年**（2001-09 至今，6,283 根）；weekly 20 年 1,043 根；monthly 25 年 300 根。
- **关键坑（已修复）**：日期区间查询 + 显式 `frequencyType` 时，Schwab 默认 `periodType=DAY`，而 DAY 仅允许 minute——daily/weekly/monthly 直接 400 "Invalid frequencyType DAILY for periodType DAY"。必须显式带 `periodType=year`（服务端 `INTERVAL_MAP` 已处理并有测试回归）。
- 盘前盘后：`extended=true` 单交易日 ~970 根分钟线（04:00–20:00 ET）vs regular 390 根。
- 边界语义：窗口起点可能带入前一交易日尾段 bar（按 bar 落窗过滤）。
- Schwab 侧 `startDate` 只收 epoch ms，直传 ISO 字符串会 400 "StartDate must be miliseconds from epoch"；本服务已做转换。

### 报价（quotes）

- 延迟：单标的 0.3–0.7s；100 个符号批量 0.44s（批量共享单次 Schwab 请求）。
- 无效符号以 `200 + {"errors":{"invalidSymbols":[...]}}` 随正常数据一并返回，消费方需检查 errors 字段。
- **指数符号：`$SPX` / `$COMPX` / `$DJI`（带 `$` 前缀、无 `.X` 后缀）有效**；旧格式 `$SPX.X` 已失效返回 invalidSymbols；指数需 `indicative=true`。
- 盘外 `isDelayed` 为 null，`quoteTime` 停留在最后成交。

### 期权链（chains）

- SPY 全链（无过滤）触发 Schwab 网关 "Body buffer overflow"，本服务原样透传为 502——**大链必须带过滤参数**：`strike_count=5` → 396KB 正常；`strike_count=10` → 791KB/680 合约；AAPL `dte=7&strike_count=5` → 280KB/240 合约/0.6s。
- 字段完整率（盘外快照，480 合约 × 54 字段）：`markChange`/`markPercentChange`/`mini`/`nonStandard` 全空（盘外正常）；`bid`/`ask`/`last`/`quoteTime` ~8% 缺失（深度虚值合约）；`inTheMoney` 50% null。盘中快照预计更完整，待交易日复测。
- 到期日：响应为 `expirationList` 新结构（非旧文档的 `expirationDates`），AAPL 24 个（2026-09-09 → 2028-12-15）。

### 其他

- **market hours**：正确反映节假日（Labor Day 周一闭市）；注意内层 product 键名不固定（`"equity"` / `"EQ"`），消费方应遍历取值而非硬编码键。
- **movers**：盘外返回 `200 + {"screeners":[]}`（静默空而非报错）；盘中可用性待交易日验证。
- **限流**：实测 ~170 req/min（127 连发/45s）全部 200、无 429、无延迟劣化（schwabdev 对 429 内置重试）；官方文档 120 req/min 未复现触发，应为带突发容忍的令牌桶，勿依赖超额配额。

### 保活

- ~~首次轮换实测：授权后 keepalive 触发 `refresh_token` grant，refresh TTL 重置回 604,764s（≈7.0 天）、`last_error` 空、期间数据接口连续可用——schwabdev 7 天强制重授权缺陷确认修复~~。**该结论已推翻**：当时读到的 TTL 是本服务自己写入的本地时间戳（自我证实），与 Schwab 服务端状态无关。
- **2026-09 修正实测**：默认 12h 周期下，重新授权后 ≤12h 即出现 `refresh-token rotation failed: ... invalid_grant`（第一次轮换就失败）——刷新空闲超过 ~30min 窗口后链已死。改为 `SCHWAB_KEEPALIVE_INTERVAL_HOURS=0.4` 后稳定运行。
- **7 天死线后续实证**：0.4h 保温周期运行稳定一段时间后，整条链在授权后约 7 天仍失效——与 Schwab 客服确认及社区共识一致：存在锚定最后登录的绝对死线，轮换无法延长，到期前必须人工重新登录。监控以 status 的 `chain_expires_at` 为准。
- 运维含义：监控盯 `/api/v1/status` 的 `keepalive.chain_dead` 与 `seconds_since_refresh`（距上次成功轮换秒数，应始终 < 0.4h × 3600 + 抖动余量；为 `None` 表示刚授权尚未轮换过，属正常）；重授权倒计时盯 `chain_expires_at` / `chain_expiring_soon`；`expires_at` 字段已修正为真实过期时刻。

## 部署

见 [compose.example.yml](./compose.example.yml)：挂载 token 目录后，授权一次、重启无需再授权；healthcheck 走 `/healthz`（slim 镜像无 curl，用 python urllib）。

## 开发

```bash
mise run test    # 服务测试（等价于 uv run pytest -q）
mise run check   # uv lock --check + ruff check/format + pytest
```

测试关键哨兵：`tests/test_store.py` 用 `schwabdev.Tokens` 直接加载本服务写入的 token 库（锁 `schwabdev>=4,<5`，schema 兼容回归）；`tests/test_keepalive.py` 回归轮换后 `refresh_token_issued == now`、失败回滚、`invalid_grant` 链死亡快速失败与超时拉满周期路径；`tests/test_schwab_config.py` 回归保活周期上界校验；`tests/test_auth.py` 回归链死亡时 409 门放行与重授权复位 `chain_dead`；`tests/test_cache.py` 回归 K 线缓存（HIT/PARTIAL/MISS/BYPASS、封闭时段边界、LRU 淘汰、拆股探测、purge 端点，注入时钟离线运行）。
