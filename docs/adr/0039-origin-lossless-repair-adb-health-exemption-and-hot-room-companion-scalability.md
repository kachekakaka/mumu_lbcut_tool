# 0039 原始流无损修复与失败源段人工管理、健康流 ADB 超时豁免与大热房伴随读写瘦身

## Status

accepted（2026-12-25 已按[T140～T146 归档方案](../../archive/docs/方案/20261225-T140至T146原始流与模拟器防丢片、大热房伴随瘦身及压测体系方案.md)完成实施、通过本机双层压测与 Playwright 浏览器护栏、通过[候选 76 台式机 E 盘全流程实机验收](../证据/验证/20261225-候选76台式机E盘T140至T146全流程实机验收.md)并随[候选 76 台式机日常版换版验收](../证据/验证/20261225-候选76台式机日常版换版验收.md)正式上线；演进 [ADR 0024](0024-session-companion-data-capture.md)、[ADR 0026](0026-room-companion-visualization-read-model.md)、[ADR 0027](0027-origin-stream-bypass-capture.md)、[ADR 0032](0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md)、[ADR 0037](0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md) 与 [ADR 0038](0038-companion-delta-rank-history-per-streamer-visitor-index-and-transport-isolation.md)）

## Context

2026-12-24 候选 75 在台式机机械 `E:` 盘执行 185.9 分钟大热房自然下播实测（`WXX577`，20.6 万条互动、4.96 万观众、3.67 万条 PK 事件、10.58 GiB 视频）与深度取证暴露出四类影响视频完整率与大热房运行性能的结构性边界问题：

1. **原始流收尾器误杀可播源片且失败源段缺乏人工处置闭环（T142）**：[timeline.py](../../src/origin_stream/timeline.py) 在统计音视频时钟复位前先对同字节内容做去重，导致音频时钟同步复位处 26 个相同静音 AAC 帧被吞掉而报「音视频时钟复位不一致」，将长达 8 分 47 秒、FFmpeg 完整零错可解的 `512.94 MiB` 原片（`r0002_p0006.flv`）永久拒收；同文件还存在未移植参考实现 `video_pts_repairs`、仅对视频未对音频做小幅 DTS 抖动容忍，以及失败源段滞留 `_录制中/origin/` 既无手动重试入口也无安全清理机制的同类短板。
2. **模拟器 ADB 瞬时变慢误杀健康录像与恢复期卡死（T143）**：`vm0` 偶发 17 分钟 ADB 响应变慢期间，非超时探针全部确认仍在目标直播间且画面音频正常（`002-待核对.mp4` 音画差 `+0.013 s`、FFmpeg 解码零错），但单次超时即永久贴 `identity_unconfirmed`、失证恢复强求连续 2 次非超时命中、且 [continuous_session.py](../../src/worker/continuous_session.py) 中 `_stream_is_healthy()` 对任意 `video_frozen_sec > 0` 一刀切否定健康状态，导致豁免机制生效仅 4 秒便被 1 秒静帧击穿并掐断录制，随后恢复流程又被 `adb screencap` 连续 8 秒超时拖慢，合计丢失 6 分 28 秒录像并误标 `待核对`。
3. **大热房伴随读写退化、前端固定超时与临时游客库写入毛刺（T140、T141、T144）**：高频 PK `scores` 帧未去重防倒退与节流（3 小时写 `43.42 MiB` / 3.67 万行，含 645 次仅排序不同重复帧与 697 次乱序倒退），[reader.py](../../src/companion/reader.py) 每次变动全量双份重读导致峰值 RSS 达 `806.56 MiB` 且 `get_summary()` 每次重演全部 3.3 万次比分变动；`_ensure_activity_index()` 每次全量回扫 17 万+ 行 `messages.jsonl` 拖慢 `visitors?sort=weight` 至 `p50=5.89 s / p99=11.94 s`，叠加 [client.ts](../../web/src/api/client.ts) 固定 `10 s` 超时触发前端报错；直播期临时游客工作库沿用默认 `synchronous=NORMAL` 与 `wal_autocheckpoint=1000` 并解析全部空 PK `scores` 行，在机械盘上产生 295 次 >1 秒慢提交（峰值 `11.78 s`）。
4. **本地与网盘压缩取舍及压测覆盖缺口（T144、T145、T146）**：实测 `raw/ws_001.bin.gz` 内 100%（2,212/2,212）抖音 WS 原始帧已被平台自带 gzip 压缩，封口二次重压仅省 `6.7%`；本机纯文本 JSONL 封口压 gzip 需多花 3.5～4 秒机械盘读写；百度网盘单场纯文本 JSONL 压缩后可省约 `137 MiB`，仅占同场 `10.6 GiB` 视频总上传量的 `1.3%`。同时仓库缺少大规模伴随/SQLite/故障注入压测与真实浏览器交互性能护栏。

## Decision

1. **原始流无损修复对齐与失败源段「永不自动删 + 手动重试／清理」（T142）**：
   - [timeline.py](../../src/origin_stream/timeline.py) 一次补齐三处无损修复：先记录音视频 `track.resets` 再执行同字节内容去重；引入兼容参考实现的 `video_pts_repairs` 处理合法重复／非单调视频 PTS；允许音频小幅 DTS 抖动（`<= 45000`）按视频同口径修复，消除可播源片误杀。
   - **失败源段永不自动删除**：`_录制中/origin/` 下因失败留存的 `.flv` 源段绝不由后台定时清理器自动删除。
   - **控制台人工处置与权限／交付边界**：在「任务详情 → 原始流旁路录制」区对失败分卷及未分卷探测失败源段提供 **「重试合卷」**（本机与局域网均可触发；成功后按常规流程发布正式卷并清源，**不自动改写已冻结或已发出的 B 站／百度单**，未发或待核对百度单重核时自动纳入）与 **「清理源段」**（物理删盘操作，**仅限录制机本机可点**并二次确认；删除后在台账标为 `manual_cleaned` 供 [baidu_origin.py](../../src/orchestrator/baidu_origin.py) 识别跳过缺源报错，仅照常记录缺卷提示，若本场百度单正处于准备／发单中则阻止清理并提示稍后重试）。
2. **健康视频流下的 ADB 瞬时超时豁免与身份恢复防抖（T143）**：
   - 直播中已确认目标直播间且采集视频／音频流保持健康时，纯 ADB 瞬时超时（如 `dumpsys` 超时）只记诊断告警与退避重试，**不直接掐断录制，也不永久贴 `identity_unconfirmed` 把正常录完的合格切片推入 `待核对`**；仅在非超时探针实际读到 `MISMATCH`／离开直播页，或采集流本身确认真实卡死／停播时才升级恢复或标风险。
   - 放宽 `_stream_is_healthy()` 对 `video_frozen_sec > 0` 的一刀切判定（允许短时偶发静帧，仅在达到真实冻结阈值、文件写停滞或确认视频层停播时判不健康），并优化已确认处于健康流／纯 ADB 慢响应时的恢复路径，避免被重复 8 秒 `adb screencap` 超时长期拖死。
3. **大热房 PK 写端节流与读端增量投影、消息活跃度增量索引及前端超时兜底（T140、T141）**：
   - **PK 写端**：`pk_events.jsonl` 对高频 `scores` 事件执行按主播排序去重、丢弃乱序比分倒退包，并按 1～2 秒最小间隔节流；开打、结束进惩罚、惩罚结束、重大比分跳变与主力贡献者名单变动不受节流限制。
   - **伴随读端**：`pk_events.jsonl` 与 `messages.jsonl` 的活跃度索引均改为按文件偏移增量尾读，不再全量清空重扫与双份驻留内存；`get_summary()` 复用已缓存的紧凑战局投影摘要，不再重复回放全部历史比分变动；同步放宽 [client.ts](../../web/src/api/client.ts) 10 秒一刀切前端超时并对重型统计查询给予合理余量。
4. **伴随本机与网盘保持原样不额外压缩，直播期临时游客库按可重建临时库调优（T144）**：
   - **保持本机 JSONL 不压缩 + `raw/` 现状不变 + 百度零复制直传**：`伴随数据/*.jsonl` 在本机保持未压缩纯文本（封口 0 额外压缩开销，便于本机直接查看或按需自压）；`raw/` 保持默认开启、录中实时流式 `.gz`、默认随网盘上传且不做封口二次重压；百度网盘维持 [ADR 0032](0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) 零复制直传，不为 `~1.3%` 的文本体积在 `网盘交付/<work_id>/` 重新引入临时压缩副本与清理状态。
   - **临时游客工作库调优**：直播期单场临时工作库（[visitors.py](../../src/companion/visitors.py)）明确定位为可由 `messages.jsonl`／榜单原档重建的中间缓冲，启用 `PRAGMA synchronous = OFF`、`wal_autocheckpoint = 4000`、`cache_size = -8192`，扩大内存去重批量提交并在 [visitor_archive.py](../../src/companion/visitor_archive.py) 跳过不含游客身份的高频 PK `scores` 行；封口导出权威 `visitors.jsonl` 仍严格保持 `fsync` 原子落盘。
5. **双层压测与真实浏览器交互性能护栏（T145、T146）**：
   - 建立默认快速（15～25 秒）与环境变量触发高负载（20 万消息／5 万游客／多房并发）的双层后端压测，覆盖热房读取延迟、RSS 峰值、SQLite 无 `ANALYZE` 执行计划与 WAL 写延迟、FLV 同步时钟复位／PTS 冲突与 ADB 超时故障注入；
   - 配套 Playwright／Edge 控制台页面交互性能测试（首屏、排序翻页、搜索与详情切换延迟及零超时报错）及实机热房巡检脚本；`T140`～`T146` 全部合为同一批实施，并等整批合包通过实机短长测后再推进日常版换版。

## Considered Options

- **封口时将 `messages.jsonl` / `pk_events.jsonl` / `visitors.jsonl` 压缩为 `.jsonl.gz`，或重压 `raw/ws_*.bin.gz`**：封口额外增加 3.5～4 秒机械盘读写且破坏本机直接查阅，`reader.py` 也需引入分块解压复杂度；`raw/ws` 已被抖音预压 gzip，重压仅省 `6.7%`，投入产出比极低。
- **本机不压缩，但在百度网盘发单前将伴随纯文本临时打成 `伴随文本.zip` 或 `.jsonl.gz`**：虽可为 3 小时大热房省约 `137 MiB` 上传空间，但仅占整场 `10.6 GiB` 视频的 `1.3%`，却需要重开临时压缩副本写入与清理链路，且打破网盘与本机 1:1 目录一致性（从网盘回拉后需手动解压才能给 MuMu 查看），权衡后维持零复制直传。
- **对超过 N 天的失败原始流 `.flv` 源段自动定时删除**：如本次 `010` 卷案例，被旧版误判的失败源段往往包含完整的 8～10 分钟有效录像，自动删除会造成不可逆丢片，改为永不自动删 + 控制台人工重试／本机确认清理更安全。
- **直播期临时游客工作库继续保持 `synchronous = NORMAL` 仅靠放大批大小缓解**：机械盘上高频 WAL checkpoint 与 sync 仍是长尾 2～11 秒毛刺主因；该库仅在播期充当去重缓存、异常随时可重建，且最终 `visitors.jsonl` 封口导出仍严格 `fsync`，设为 `synchronous = OFF` 在保证权威原档安全前提下根治写抖动。
- **拆分 P0 止血（T142、T143）与性能优化（T140、T141、T144～T146）为两批分次换版**：合为同一批并配合新建压测与页面性能护栏一次性出包验证，避免反复换版与重复实机长测。

## Consequences

- 同步更新 [CONTEXT.md](../../CONTEXT.md) 中 `身份失证`、`PK Battle Capture` 与 `Origin Stream Volume` 的领域边界定义。
- `origin_stream_volumes`／`origin_stream_segments` 需在实施阶段明确人工清理态（如 `manual_cleaned`）并与 [baidu_origin.py](../../src/orchestrator/baidu_origin.py) 核验联动，不新增定时删片任务。
- 实施与验证全程不使用 SHA-256，保留台式机机械 `E:` 盘的 `r0002_p0006.flv` 实机样本作为 `T142` 端到端回归素材之一。

## 2026-12-25 补充决定（户外抖动房成对倒带重播同卷择优消重与无重复包顺延保底）

针对户外手机直播信号抖动期间上游 CDN 反复将音视频成对倒退 `0.2～4.3 秒` 重推旧 GOP 缓存、而首遍局部缺帧导致逐包去重后残留乱序旧包触发 `MediaInvalid` 的实机边界，[timeline.py](../../src/origin_stream/timeline.py) 在单卷离线时间线分析阶段按有界短窗识别倒退段：**仅当倒退窗内存在与前序逐字节一致的视频原包实锤**时认定为同纪元 CDN 重播，在同卷内消重接续（重播段从视频关键帧起头且覆盖更完整时回退首遍残尾换用完整重播段以补回首遍漏帧，否则保留首遍并剔除落后于已输出水位的重叠残包），不拆碎分卷也不重复播放；**无重复视频包实锤的成对时间回退**（如推流端断连重推致时钟归零的新画面，含 `<= 0.5 秒` 成对复位）一律清空去重窗作为新时钟纪元顺延拼接，绝不误删新直播内容；合成后仍以随包 FFmpeg 严苛双轨解码兜底，不通过时照旧拒发并保留原 `.flv` 不删。
