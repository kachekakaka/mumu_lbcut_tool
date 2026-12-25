# 0040 WS 官方边缘调度回退、封口场次按需读索引隔离与伴随全链路读写解耦

## Status

accepted（2026-12-25 已完成 `T147`～`T153` 全量实施、本机双档重压与 Playwright 无头 Edge 护栏、台式机机械 `E:` 盘[候选 77 全流程实机验收](../证据/验证/20261225-候选77台式机E盘T147至T153全流程实机验收.md)，并已与 `T154`～`T158` 合并通过[候选 78 E 盘大房与上传验收](../证据/验证/20261225-候选78台式机E盘T154至T158全流程实机与上传验收.md)及[候选 78 台式机日常版换版验收](../证据/验证/20261225-候选78台式机日常版换版验收.md)正式上线日常版；演进 [ADR 0026](0026-room-companion-visualization-read-model.md)、[ADR 0027](0027-origin-stream-bypass-capture.md)、[ADR 0032](0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md)、[ADR 0033](0033-companion-selective-collection-and-guest-auth-routing.md)、[ADR 0038](0038-companion-delta-rank-history-per-streamer-visitor-index-and-transport-isolation.md) 与 [ADR 0039](0039-origin-lossless-repair-adb-health-exemption-and-hot-room-companion-scalability.md)）

## Context

候选 76（`T136`～`T146`）上线后，对照同机 `douyin_live_lab` 的线上原档实证与全仓源码复盘，当前项目在协议容灾与伴随采集／查询全链路性能上仍存在五处尚未收敛到底的结构性开销：

1. **上游协议与选流容灾缺口**：[protocol.py](../../src/companion/protocol.py) 忽略了 `/webcast/im/fetch/` 握手响应下发的官方边缘节点 `Response.push_server`，固定死连老域名 `webcast5-ws-web-hl.douyin.com`（纯游客直连 WS 亦无边缘节点回退）；[quality.py](../../src/origin_stream/quality.py) 仅按档位键名 `ao` 拦截纯音频流，未核对流 URL 查询参数中的 `only_audio=1`／`audio_only=1`。
2. **历史大场冷读双遍扫盘与缓存释放后重扫悬崖**：[reader.py](../../src/companion/reader.py) 在 `sync_messages()` 与 `_ensure_activity_index()` 中对同一份 20 万行 `messages.jsonl` 重复执行两遍逐行 `json.loads()` 与逐对象 `sys.getsizeof` 计费（机械盘冷开耗时 `20.07 s + 9.40 s`、驻留约 `306 MiB`），且已封口历史场次在内存缓存淘汰或服务重启后仍需重新全量扫盘。
3. **热房游客权重排序全表失效与高频短命只读开库**：直播期每新增 1 条消息即令整张游客排序缓存失效并从 SQLite 全表重扫近 5 万名游客（含逾 90% 无互动变化的沉默观众），同时 `_profiles()` 与跨场检索在每次请求中反复新建与关闭只读 SQLite 连接，在 Windows 机械盘及文件钩子下易产生数十毫秒至秒级开库抖动。
4. **跨主播检索全分库二次回查与封口逐人单条 SQL 往返**：[visitor_index.py](../../src/companion/visitor_index.py) 在模糊命中上千人时对全部分库串行二次水合全部命中者（而非仅当前页展示项），且 `ingest_session()` 封口写入按人逐条执行多次 SQL 往返。
5. **采集端双倍解码、读写共用默认线程池与前端冗余轮询**：[parser.py](../../src/companion/parser.py) 对高频消息同时执行动态 `message_factory` 反射 `ParseFromString` 与手写 wire 扫描；[manager.py](../../src/companion/manager.py) 每帧 WS 落盘／回 ACK 与 FastAPI 只读查询共用全局 `asyncio.to_thread` 默认线程池，且 [raw_archive.py](../../src/companion/raw_archive.py) 在写锁内执行 `gzip` 压缩；前端 [poller.ts](../../web/src/poller.ts) 在后台标签页持续轮询，[RoomsView.vue](../../web/src/views/RoomsView.vue) 在播每 5 秒无条件并发请求 5 路接口争抢读槽。

## Decision

全程保持主调度 SQLite `v12` 与每主播自然年观众库 `v2` 表结构不变、零新增 SHA-256、不改动本机 `伴随数据/*.jsonl` 纯文本形态与百度网盘零复制直传契约：

1. **WS 官方白名单边缘调度顺位回退与纯音频 URL 参数兜底**：
   - 登录 WS 解析 `Response.push_server` 并经严格官方三级域名白名单校验（仅放行无凭据、默认/`443` 端口的 `wss://webcast*.douyin.com/webcast/im/push/v2/`），在单次建连预算内按「本次握手白名单节点 → 进程内最近成功节点 → 默认 `webcast5-ws-web-hl.douyin.com`」复用同次签名顺位回退（遇取消、预算耗尽、401/403 鉴权拒绝或建连后断线立即中止）；纯游客直连 WS 共享「进程内最近成功节点 → 官方边缘 `webcast100-ws-web-lf.douyin.com` → 默认 `webcast5-ws-web-hl.douyin.com`」顺位回退；维持现行 10 秒心跳与登录收普通礼物边界不变。
   - [quality.py](../../src/origin_stream/quality.py) 选流统一剔除 URL 查询参数中 `only_audio` 或 `audio_only` 为真值的纯音频流。
2. **单遍流式合扫与已封口场次「工作数据目录隔离 + 首次回看按需读索引 + LRU 淘汰」**：
   - 将消息概览偏移扫描与活跃度统计合并为单遍扫描，移除逐行深层冗余遍历与逐对象 `sys.getsizeof` 计费。
   - 对已封口（`visitors_sealed=true`）的历史场次采用**首次点开回看读完后按需生成**（下播封口时不额外写）的可丢弃派生读索引，统一存放在工作数据目录 `companion_cache/` 下（绝不写入 `<场次目录>/伴随数据/`，零污染录像目录与百度网盘上传清单）；以原文件字节大小与修改时间戳核验一致性（零 SHA-256），设总容量上限（默认 `512 MiB`）按 LRU 自动淘汰最久未访问索引，缺失或失配时透明回退读取权威 `.jsonl` 原档重建。
3. **增量游客名册活跃子集重排、有界只读连接复用与年库 Top-K 延迟水合／批量封口**：
   - 单场读缓存按 `id > last_max_id` 增量同步紧凑游客名册，拆分有互动/上榜权重的活跃观众与按进房 `id` 定序的零互动沉默观众，消息增长时仅重排活跃子集并直接拼接沉默队尾；对活跃游客工作库与高频主播年库实施有界只读 SQLite 连接复用，在缓存释放、封口切库或重建年库前安全关闭句柄。
   - [visitor_index.py](../../src/companion/visitor_index.py) 跨主播搜索改为各分库先取局部候选轻量排序键、归并当页 Top-K 后仅对当页展示项跨库水合曾用名与总场次；`ingest_session()` 改为分批 `IN` 预取已有 `person`、内存合并后 `executemany` 批量写入。
4. **伴随采集专用写线程池隔离、高频消息单遍 wire 解码与控制台后台静默／按水位刷新**：
   - 伴随采集落盘与回 ACK 使用独立专用小型写线程池，与 FastAPI 查询读池物理隔离；WS 接收队列有积压多帧时合并吸干写盘，`raw/*.gz` 分块压缩移出文件写锁，消除每帧配置文件重复 `stat`；高频消息移除无谓的动态 `message_factory` 全树反射解码，统一复用单遍 wire 索引提取字段。
   - 网页控制台在 `document.hidden` 后台态暂停周期轮询、切回前台立即补刷一次；房间数据页在播自动轮询先拉轻量 `summary`，按消息数、进场数、榜单版本与 PK 摘要水位指纹仅刷新实际变化的子面板。

## Considered Options

- **将单场派生读索引直接存放在 `<场次目录>/伴随数据/` 内**：会污染正式录像场次目录，且与 [ADR 0032](0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) 百度网盘零复制直传的 `1:1` 原档契约冲突（要么多传内部缓存文件，要么在发单清单中额外维护过滤规则），放入工作数据目录 `companion_cache/` 职责更干净。
- **每场下播封口时一律同步生成单场读索引（A1）**：无人值守录播下多数场次录完直接自动备份网盘、并不逐场点开回看；在单遍合扫已将首次硬读降至数秒的前提下，按需在首次回看后生成读索引（A2）既能保证回看复访 `< 100 ms` 秒开，又避免下播收尾期额外磁盘 IO 与冷场挤占缓存额度。
- **完全不落盘单场读索引（B）**：虽零额外磁盘缓存，但内存缓存释放或服务重启后在机械盘重开 20 万行历史大场仍需数秒扫盘，未达极限顺滑体验。
- **仅对登录 WS 启用边缘回退、纯游客直连 WS 维持单节点**：纯游客模式与降级采集同样面临单老节点抖动风险，共享进程最近成功边缘节点与官方边缘节点回退成本极低且容灾一致。
