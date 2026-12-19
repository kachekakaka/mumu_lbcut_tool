# 0032 伴随原始报文按段只读留存、自然年观众索引库与百度网盘伴随零复制直传

## Status
accepted（2026-12-19 已完成第 4 批核心实现、自动化测试及候选 60 双大房实机短测与 63 分钟双房并发长测验收；对应[第 4 批归档方案](../../archive/docs/方案/20261219-第四批伴随采集与自然年观众库及网盘零复制直传方案.md) T87、T93、T82、T95、T97，演进 [ADR 0024](0024-session-companion-data-capture.md)、[ADR 0026](0026-room-companion-visualization-read-model.md) 与 [ADR 0030](0030-baidu-live-session-activation-and-companion-isolation.md)）

## Context
前 3 批完成录播瘦身、交付隔离与 `v11` 数据库底座后，伴随采集与相关交付链路剩余四类结构性取舍：
1. **原始报文丢弃与榜单噪音刷屏**：原 [ADR 0024](0024-session-companion-data-capture.md) 规定不保留 WebSocket 原始二进制帧与榜单原始 HTTP 响应体，导致点赞及未解析字段事后无法补提；同时抖音千钻榜与 34 榜并不返回真实可信分值、排名变动本身无效，按旧口径把分值／名次／在线状态微调都当成变动会带来大量重复快照。
2. **伴随百度网盘交付过度防御与副本复制包袱**：原有 [baidu_evidence.py](../../src/orchestrator/baidu_evidence.py) 与 [baidu_snapshots.py](../../src/orchestrator/baidu_snapshots.py) 对伴随文件设了硬编码的 `1 GiB / 1,000 文件` 上限，逐级遍历重解析点、反复校验 4 元 `inode/mtime_ns` 文件指纹防篡改，并在发单前把追加型伴随文件完整复制一份到 `网盘交付/<work_id>/伴随数据/`，既增加无谓维护复杂度，也会阻碍伴随原始报文自然接入网盘备份。
3. **单场临时游客库反复建删与跨场搜人缺失**：原 [ADR 0026](0026-room-companion-visualization-read-model.md) 仅支持单场只读查看，每次看已封口历史场次都会临时从 `visitors.jsonl` 重建并丢弃 `.read.sqlite3`，且无法跨场检索某观众出现过哪些场次与总场次数。
4. **伴随开机扫盘、写盘放大与手停误标告警**：`archive_repair.seed()` 开机将全部历史场次塞回巡检、直播期每 512 行反复开关建表并高频 `fsync` `meta.json`、协议端未复用 `httpx.AsyncClient` 与 QuickJS 上下文、`list_rooms()` 对 `stopped` 历史场次未走免扫盘路径；此外，手动停录后原始流 `stopped_by_user` 在任务聚合页被误投影为 `原始流异常（stopped_by_user）`。

## Decision
1. **伴随原始报文按段只读归档 + 榜单变更统一收口为「去重人员名单集合变化」（T82）**：
   - 在全局伴随设置增加原始报文留存开关（**默认开启**）。开启时将 WebSocket 下行原始帧（含 `im/fetch` 初始响应、点赞与未接入消息）以可拼接分块 `gzip` 流写入 `<场次目录>/伴随数据/raw/ws_NNN.bin.gz`，将榜单原始 HTTP JSON 写入 `raw/rank_thousand_NNN.jsonl.gz` 与 `raw/rank_34_NNN.jsonl.gz`。
   - **按续播段次编号只读**：每次开录或续播启用新编号段文件，封口后永不向旧文件追加；**绝不落盘任何 Cookie、请求头或带签名 URL**；录像盘空间不足或写盘异常时仅告警并降级暂停原始报文写入，绝不阻断录播或业务伴随。
   - **业务榜单历史快照与原始榜单响应共用同一变动口径**：由于平台榜单不带真实分值且排名无效，两者统一改为**仅在去重后的上榜人员名单集合相比上次发生变化时**（含 1 进 1 出换人，忽略名次、分值文案和在线状态波动；首次拉取必留）才追加记录。
2. **百度网盘伴随交付去过度防篡改、去 `1 GiB / 1,000` 死上限、全面零复制直传（T82 + 交付减负）**：
   - 百度网盘主播设置中在「包含伴随」下新增独立子勾选「同时备份伴随原始报文」（`include_companion_raw`，**默认勾选**）。
   - 取消 `baidu_evidence.py` 的 `MAX_BYTES = 1 GiB`、`MAX_FILES = 1000` 硬限制，并移除发单链路中逐级重解析点校验、4 元 `inode/mtime_ns` 防篡改拦截与 `网盘交付/<work_id>/伴随数据/` 临时副本复制／硬链接机制。
   - 发单前仅做**最小必要核实**：确认本场已自然下播且对应写者已收尾封口、清单所列文件存在且可读、保留 `request_key` 幂等防重发；`网盘交付/<work_id>/` 仅存放轻量 `upload.yaml` 清单，所有录像、原始流、`伴随数据/` 结构化文件及（勾选时）`伴随数据/raw/` 文件全部直接引用原路径交付。
3. **自然年观众索引库与轻量跨场搜人（T95）**：
   - 在工作数据目录维护按场次开始时间（北京时间）分卷的 `<data_dir>/visitor_index/visitors_YYYY.sqlite3`（WAL 模式），各场次目录的 `visitors.jsonl` 仍为唯一权威原档，不搬入录像根目录、不跨盘分裂。
   - **封口时批量入年库**：直播中维持单场轻量工作库（结合 T87 改为全程复用单一连接），场次封口导出 `visitors.jsonl` 时一次性按 `(target_id, room_id)` 幂等批量写入对应自然年库，避免多主播同播争抢共享年库写锁。
   - **轻量结构与归并边界**：年库维护「跨场人物花名册（按有效 `uid`/`sec_uid` 归并，含最新昵称、历史曾用名、已知财富等级）」与「场次打卡表（场次、主播、开始时间、当场展示名与等级；纯匿名／无有效 `uid` 与 `sec_uid` 的神秘人保留单场行 `person_id IS NULL`，绝不跨场误拼）」。既不扫描 `messages.jsonl` 计算跨场营收，又让历史单场房间页直接读年库彻底淘汰临时 `.read.sqlite3` 重建。
   - **控制台入口与旧数据边界**：在「房间数据」页顶部提供「跨场搜观众」入口（支持昵称／曾用名／`uid`／`sec_uid` 与主播／年份筛选），并在单场公屏／榜单／游客列表点人提供「查 TA 历史场次」一键跳转对应场次并自动按人筛选（允许局域网只读访问）。当前尚无存量旧数据，不做开机旧场次历史补扫；仅保留年库缺失或损坏时的按年重建恢复入口。
4. **伴随全链路瘦身与手停状态纠偏（T87、T93、T97）**：
   - **T87**：`archive_repair.seed()` 仅扫描未终态或仍有补导任务的场次，文件印记未变复用已有 `message_count`；直播期 `meta.json` 与库摘要解耦降频刷盘（状态切换与封口仍强刷）、单场游客工作库直播期复用单个连接、历史榜非空时跳过 `latest.json` 重复入库。
   - **T93**：单条 Protobuf 消息一次 `parse_wire_fields` 复用并把 `decode_push_frame` 与消息写盘合并为单次线程切换；复用长连接 `httpx.AsyncClient` 与受保护的 QuickJS `Context`，凭据与配置按文件印记缓存并消除单次拉榜双读 YAML；`reader.py` 榜单历史改单句柄顺序滚动读、`list_rooms()` 将 `stopped` 历史场次纳入免扫盘路径并先分页再局部聚合、历史缓存改真 LRU 并允许回收超期空闲的 `live` 槽。
   - **T97**：保留原始流底层 `permanent_error_code='stopped_by_user'` 供百度手停复核使用，但 `task_queries.py` 的异常判定、状态聚合、异常摘要与 `has_issue` SQL 筛选均排除 `stopped_by_user`，并在详情页以中性文案展示「已手动停止」。

## Considered Options
- **保留原有业务榜单按分值／名次变化记录，仅 T82 原始 JSON 按人员集合去重**：榜单接口不带真实分值且排名无效，业务历史继续按无意义波动记快照只会制造噪音。
- **保留百度网盘 `1 GiB / 1,000` 限制、4 元文件指纹防篡改及 `messages.jsonl` 临时复制**：在内部自用场景属于过度防御，带来大量高维护成本代码和双倍写盘开销；极端情况下若同 `room_id` 在传网盘的几分钟内复播追加导致单次上传失败，重传即可且绝不损坏本地原档。
- **直播期间实时把每批游客写入共享 `visitors_YYYY.sqlite3`**：会引入多主播并发写锁竞争与未封口半成品回滚复杂度，不如封口一次性几十毫秒批量入库简洁可靠。
- **在年库内同时统计每人每场发言数与估算送礼钻数**：会迫使封口重扫整场 `messages.jsonl`，偏离轻量打卡索引定位，也易与平台真实结算口径混淆。
- **把 `visitors_YYYY.sqlite3` 放进录像根目录旁**：更换录像盘或多录像根目录时会导致年库分裂，且与录像写盘争抢同一磁盘 I/O。

## Consequences
- 同步修订 [CONTEXT.md](../../CONTEXT.md)（新增 `Companion Raw Archive` 与 `Annual Visitor Index`，更新 `Rank Change Snapshot`、`Room Companion View` 与 `Baidu Netdisk Auto-Upload`）、现行需求／设计／接口契约文档。
- 不需要升级主调度 SQLite 库版本号（仍保持 `v11`，年库独立存放于 `<data_dir>/visitor_index/visitors_YYYY.sqlite3`）；百度网盘不再使用 `baidu_snapshots` 伴随文件复制逻辑，相关表字段与清理流程将大幅简化。
- 极端边界明确：若同一 `room_id` 恰好在百度网盘上传进行中复播并向 `messages.jsonl` 追加，该次上传可能失败需重试，但本地原档与按段只读的 `raw/`、录像均不受影响。
