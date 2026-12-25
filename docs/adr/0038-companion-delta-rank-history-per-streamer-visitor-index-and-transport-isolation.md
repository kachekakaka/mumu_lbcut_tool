# 0038 伴随读缓存自回收、30/34 榜关键帧增量历史、每主播自然年观众库与双通道连接池物理隔离

## Status

accepted（2026-12-25 已按[T136～T139 归档方案](../../archive/docs/方案/20261224-T136至T139伴随读缓存榜单瘦身每主播年库与连接池隔离方案.md)完成实施、通过[候选 75 台式机 E 盘 3 小时大热房短长测验收](../证据/验证/20261225-候选75台式机E盘T136至T139全流程实机验收.md)并随[候选 76 台式机日常版换版验收](../证据/验证/20261225-候选76台式机日常版换版验收.md)正式上线；演进 [ADR 0026](0026-room-companion-visualization-read-model.md)、[ADR 0032](0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md)、[ADR 0033](0033-companion-selective-collection-and-guest-auth-routing.md)、[ADR 0035](0035-rank-webcast-uid-consolidation-and-mystery-alias-isolation.md) 与 [ADR 0037](0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md)）

## Context

2026-12-24 台式机日常版只读实测与本机 SQLite 压测（证据见仓外 `rc74_swap/perf_and_storage_audit.json` 与 `verify_douyin_pitfalls.json`）暴露出伴随读层、落盘、检索与传输层的四类结构性短板：

1. **万人大场读缓存账本漏检与整场 `503` 锁死（T136）**：[reader.py](../../src/companion/reader.py) 对 `visitors?sort=weight` 缓存全量丰富字典（12,296 人计费 `24.02 MiB`），叠加消息/三榜/活跃索引 `20.13 MiB` 超过 `43 MiB` 上限；循环内未同步写入 `sorted_visitors_bytes` 导致漏检放行，完成后又因 `_reserve()` 只回收其他房间而不回收本房闲置子缓存，导致同场 `summary`／`messages`／`ranks`／`pk` 全部持续返回 `503 room_index_pending`；此外 `get_summary()` 与 `_ensure_activity_index()` 仅需最新榜人数或末版快照，却全量解析 `rank_30_history.jsonl`（25.6 MiB）与 `rank_34_history.jsonl`（6.8 MiB），拖累冷开达 `4.2～13.3 s`。
2. **30／34 榜衍生历史高重复快照与播期高频 `fsync`（T137）**：相邻快照分别有 `96.0%`／`88.7%` 相同人员却逐行全量重写含大量 `null`/`false` 空白占位的 `~81.5 KB` 整表，合计 `100.5 MiB` 占伴随衍生体积 `64%`；[archive_writer.py](../../src/companion/archive_writer.py) 每次榜单变动都对 `*_latest.json` 执行 `mkstemp + fsync + replace`（单场 `417` 次 `fsync`）。
3. **全站共享年库严重冗余与跨场搜人退化全表扫（T138）**：旧版 `visitors_2026.sqlite3` 仅 7 场即达 `58.07 MiB`（裸数据 `25.82 MiB`），因 51B `(target_id, room_id)` 在主表与 4 棵索引抄录 5 份、`session_appearance` 冗余存 `uid`/`sec_uid` 与 73B `webcast_uid`、`person_alias` 对 99.5% 未改名用户全员复写现用名并挂死索引 `person_alias_lower`；[visitor_index.py](../../src/companion/visitor_index.py) 单一 `OR` 查询导致精确查 UID 退化为全扫耗时 `293 ms`、单主播模糊查字耗时 `551 ms`。本机压测进一步证实：即使瘦身后，若全站合库涨至 `250 万`独立观众（`~1 GiB`），模糊昵称检索仍会达到 `0.8～1.5 s` 明显停顿，而按主播拆分在 `5～20 万`人规模下可稳定维持 `10～75 ms`。
4. **双通道共享默认带 `CookieJar` 的 `httpx.AsyncClient`（T139）**：[manager.py](../../src/companion/manager.py) 中登录通道 `gate` 与游客通道 `guest_gate` 共用同一个 [DefaultCompanionTransport](../../src/companion/protocol.py) 及默认启用 `CookieJar` 的客户端，`Set-Cookie` 自动落入共享罐中，存在向无显式 `Cookie` 头游客请求或热切换后新账号串号的风险。

## Decision

1. **读缓存扩容至 `256 MiB`、紧凑排序缓存、最新榜懒读与本房自回收不锁场（T136）**：
   - 将 `CompanionRoomReader` 总读缓存预算从 `43 MiB` 放宽至 **`256 MiB`**（仍保留 5 分钟闲置自动释放）；
   - 修复循环内增量计费漏检；将 `sorted_visitors_cache` 由整行字典数组重构为仅缓存排序后的紧凑整数行 ID 数组（`array('I')`，1.2 万人由 `~24 MiB` 降至 `~48 KiB`），按页仅回查并丰富当前页条目；
   - `get_summary()` 与 `_ensure_activity_index()` 对三榜仅读取轻量 `*_latest.json`（不触发全量 `rank_*_history.jsonl` 解析）；
   - `_reserve()` 在释放他房后若仍超限，优先回收本房可重建闲置子缓存（翻页页缓存、排序缓存、旧历史榜单选中快照等）；若单次重请求仍触顶，仅对当前请求局部降级或报错而不污染缓存账本，绝不拖死同场其他只读接口。
2. **30／34 榜历史改为「关键帧 + 增量补丁 + 去空字段」纯文本 JSONL，播期 `*_latest.json` 免 `fsync`（T137）**：
   - 保持 `.jsonl` 纯文本逐行追加形态与既有 `rank_30_history.jsonl`／`rank_34_history.jsonl` 文件名，不动 `raw/` 原始报文留存口径、百度网盘清单元数据与 30 榜默认 30 秒轮询节拍；
   - 写入条目剔除 `null`／`false` 等默认空值；30／34 榜历史采用周期完整关键帧 + 中间增量补丁（记录相对前版的排位顺序与新增／属性变更人员），实现体积压降 85%～95% 并加速读层与游客归档；`rank_thousand_history.jsonl`（单场仅数十 KiB）仅做去空字段保持完整快照；
   - 直播期间 `*_latest.json` 原子替换改用 `sync=False`（与 `messages.jsonl`、`meta.json` 一致），仅在封口收尾 `flush_ranks()` 时执行 `fsync`；按内部开发无包袱原则，读层直接切至新格式，不维护旧全量历史兼容层。
3. **观众索引库改为「每主播按自然年独立分库」+ 深度瘦身 + 移出 `webcast_uid` + 窄覆盖索引分流检索（T138）**：
   - **按主播独立分库**：目录布局演进为 `<data_dir>/visitor_index/<target_id>/visitors_YYYY.sqlite3`（WAL 模式），各主播物理隔离、支持按主播单独重建或清理；表内免存冗余 `target_id`，不限主播全局搜人与跨主播历史查询遍历现存主播年库并在内存中按 `uid`/`sec_uid` 归并；
   - **深度表结构瘦身（不迁移旧库，旧结构直接放弃重建）**：`indexed_session` 引入紧凑整数 `session_id` 代键替代 51B `(target_id, room_id)`；`session_appearance`（及 `pk_external_appearance`）仅在 `person_id IS NULL` 冲突行时存 `uid`/`sec_uid`，正常关联行不冗余复写并去掉 `sa_room_uid`/`sa_room_sec` 大索引改用紧凑 `(session_id, person_id)`；`person_alias` **仅存储与 `person.latest_nickname` 不同的真实历史曾用名**（淘汰 99.5% 现用名复写与死索引 `person_alias_lower`）；同值 `display_name`/`nickname` 存 `NULL` 读取时回填；`person_sec` 改用 12 字节后缀索引并在写锁内保障唯一性；
   - **移出单场 `webcast_uid`，遇蒙面行懒读本场 `visitors.jsonl`**：鉴于 `webcast_uid` 跨场必换（见 [ADR 0035](0035-rank-webcast-uid-consolidation-and-mystery-alias-isolation.md)），年库彻底移除 `webcast_uid` 列及 `sa_room_wuid` 索引，亦不另建映射表；常规 99% 含有效 `uid`/`sec_uid` 查询零开销，仅当回看已封口旧场次实际遇到缺 `uid`/`sec_uid` 的蒙面行（或匿名房纯 `wuid:` 活跃度桥接）时，按需扫一次该场 `visitors.jsonl` 并在 `256 MiB` 读缓存中建立内存字典复用；
   - **分流检索与窄覆盖索引（不引入 FTS5）**：查询按输入特征拆路——精确 `uid`/`sec_uid` 直走唯一／后缀索引（`< 1 ms`）；模糊昵称／曾用名检索（完整保留 1 字、2 字与任意子串匹配）采用 `person.nick_lower` 实存小写列与 `person_nick_lower` 窄覆盖索引（SQLite 3.39.4 实测表达式索引无法命中 `COVERING INDEX`）配合 `instr()` 扫描并合并极小的 `person_alias` 表，先拿到少量命中 `person_id` 再关联场次计数（不引入 SQLite FTS5，避免 `trigram` 对 1～2 字中文失效与倒排索引体积反胀）。
4. **登录与游客传输池物理分离、禁用自动 `CookieJar`、换凭据重建 Auth 池（T139）**：
   - `CompanionManager` 为 `AccountGate`（登录）与 `GuestGate`（游客）分别持有物理独立的传输实例与底层连接池（`auth_transport`／`guest_transport`，退出时统一 `aclose()`，凭据实时核验复用 `auth_transport`）；
   - `DefaultCompanionTransport` 彻底禁用自动 `CookieJar`（不持久化任何响应 `Set-Cookie`，仅透传显式构造的请求 `Cookie` 头）；
   - 录中热切换网页凭据（T51）或凭据触发 `401`/`403` 失效时，主动关闭并重建 `auth_transport` 底层 HTTP 长连接池，切断新旧账号的 TCP/TLS 连接复用，不影响 Guest 池与在连 WS。
5. **实施节奏**：T136～T139 合批一次实施、合包完成本机回归与实机短长测后换版，不拆成两批发布。

## Considered Options

- **将 T136～T139 拆为「零格式止血」与「存储重构」两批发布**：四项全部位于 `src/companion/` 且读缓存、榜单历史、游客归档与年库查询互相联动，合批一次出包与短长测更省心且避免重复验收。
- **维持读缓存 `43～64 MiB` 紧上限**：主力录播台式机内存充裕，放宽至 `256 MiB`（伴 5 分钟闲置释放）可在不增加长驻占用的前提下支持多场秒切与超大场安全缓冲。
- **30／34 榜历史采用「去空字段 + 封口 gzip（`.jsonl.gz`）」或仅去空字段**：封口 gzip 仍需在播期写满全量行并在读层／游客归档反复解压解析 6 万+ 重复条目，且需改动百度网盘后缀；仅去空字段仅省 ~35%，无法根治 89%～96% 重复快照。
- **同步修改 `raw/` 榜单留存或拉长 30 榜默认 30 秒轮询**：`raw/` 属于事后补解原始黑匣子，且 30 榜周期已有现成配置可按需调整，本次不收缩原始留证口径。
- **维持全站单年库 `visitor_index/visitors_YYYY.sqlite3`**：虽然总盘略省 10%～25%，但本机压测显示单库涨至 `250 万`人（`~1 GiB`）时，即使配合窄覆盖索引单主播模糊查字也会慢至 `0.8～1.5 s`；用户日常以盯少数主力主播为主、较少全局搜人，改为每主播独立年库可将单主播检索长期锁在 `10～75 ms` 且物理隔离便于单主播清理与重建。
- **在年库引入 SQLite FTS5 倒排索引，或把搜人收窄为仅前缀匹配**：FTS5 `trigram` 不支持 1～2 字中文且显著膨胀库体积；仅前缀匹配会令按后缀／外号找人失效，均不可取。
- **在年库中保留 `webcast_uid` 列或单建第 3 张 `session_wuid_map` 映射表**：全量建表体积一点未省反而略增（300 场多占 `250～300 MiB`）；稀疏建表则因戴面具无 `uid` 的消息不入 `visitors.jsonl` 而必须封口重扫整场 `messages.jsonl`；复用场次目录现成的 `visitors.jsonl` 按需懒读兼顾零膨胀、零封口开销与 100% 神秘人双显。
- **为历史旧年库或旧全量榜单保留迁移／兼容层**：按项目内部开发约定且用户确认不保留旧版测试工作区包袱，直接以干净新格式与新结构实施。

## Consequences

- 已同步更新 [CONTEXT.md](../../CONTEXT.md)、[需求说明](../需求说明.md)、[设计说明](../设计说明.md) 与 [控制台接口契约](../控制台接口契约.md)（含可选 `target_id` 的年库重建参数说明）。
- 新版年库写入 `PRAGMA user_version = 2`，不迁移旧版 `visitor_index/visitors_YYYY.sqlite3` 单库文件；换版后新封口场次自动落入 `<target_id>/visitors_YYYY.sqlite3`，历史已封口场次可随时通过「重建年库」从权威原档 `visitors.jsonl`／`pk_events.jsonl` 恢复。
- 实施与联调过程不使用 SHA-256 摘要，榜单人员变动判定继续使用显式集合对比。
