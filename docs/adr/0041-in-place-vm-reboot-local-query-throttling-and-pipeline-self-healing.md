# 0041 模拟器保号原地重启、查房池局部限流免停服与三通道防断流自愈边界

## Status

accepted（2026-12-25 已完成 `T154`～`T158` 全量实施与归档[专项方案](../../archive/docs/方案/20261225-T154至T158模拟器原地重启保号主控后台免停服隔离与三通道防断流自愈方案.md)，随未改动**候选 78**通过[台式机 E 盘大房全流程与双端真传验收](../证据/验证/20261225-候选78台式机E盘T154至T158全流程实机与上传验收.md)并完成[候选 78 台式机日常版换版验收](../证据/验证/20261225-候选78台式机日常版换版验收.md)上线；演进 [ADR 0015](0015-auto-retry-while-live-without-manual-unblock.md)、[ADR 0027](0027-origin-stream-bypass-capture.md)、[ADR 0028](0028-instance-binding-priority-preemption-and-guest-origin-stream.md)、[ADR 0033](0033-companion-selective-collection-and-guest-auth-routing.md) 与 [ADR 0036](0036-query-process-reclaim-isolation-and-upload-control-timeout-contract.md)）

## Context

在无人值守多路长录场景下，对照源码与实机运行边界排查出四类会让单通道甚至全站在主播仍在播时停摆或周期性丢数据的架构取舍缺口：
1. **模拟器死守坏实例 vs 贸然换机丢登录态**：[ADR 0015](0015-auto-retry-while-live-without-manual-unblock.md) 此前让受调度 Worker 在原任务内无上限等待设备准入与重进房起流；一旦该实例闪退、ADB 死锁或内部 `MediaCodec` 卡死，任务会整场挂死在该实例上。但若一遇实例异常就立即退出换机，池内另一台空闲实例往往未登录抖音账号（`douyin_logged_in = 0`），直接换机会无谓丢失已登录观看态；同时 `finish_job(code=20)` 写入的 `reason='device_offline'` 未纳入可开机白名单，也会导致高／中优先级主播跳过重开已登录机而误落未登录机。
2. **局部查房进程卡死或后台线程瞬时锁冲突触发全站停服／常驻协程静默暴毙**：[ADR 0036](0036-query-process-reclaim-isolation-and-upload-control-timeout-contract.md) 规定后台滞留未退出的查房子进程达到 `3` 个（以及首次刷 MuMu 实例遇非超时错误）时抛致命异常终止整个录播服务；同时后台切片核验（`MediaQueue.tick`）与归档（`_archive_tick`）在主调度线程裸收 `future.result()`，一旦撞上瞬时 SQLite 忙锁也会直接击穿主调度线程停服；而原始流后台合卷协程（`OriginStreamManager._finalize`）与整场／手动交付协程（`SessionDeliveries._run`）存在循环外层漏捕异常缺口，单次锁超时或单笔异常就会使后台合卷或全站 B 站／网盘发单静默永久退出。
3. **原始流高档坏流周期自残切流、排队无视优先级与低盘一次性判死刑**：高档位（如原画漏网 H.265 或坏节点）不可用降档录制后，固定 120 秒升档冷却会每 2 分钟主动切断正常低档流；4 路并发队列按添加时间 FIFO 排队导致高优先级主播饿死；同盘模拟器验片瞬时双倍空间预留触发 `< 10 GiB` 低盘停拉后，本场 `disk_stopped=1` 永不恢复。
4. **伴随登录业务层掉线拒不降级与外部凭据瞬时锁误标失效**：WS 握手 `401`/`403` 或 `im/fetch` HTTP `200` 未登录异常包未走纯游客降级（导致混合模式整场 WS 空转断采），而 `external_yaml` 外部文件／只读库遇瞬时锁争用却会持久化覆写本机凭据为 `invalid`。

## Decision

1. **模拟器「先原地重启当前机器保登录态，救不活再退调度兜底」**：
   - 受调度 Worker 遇到当前实例已关机、等待实例／ADB 就绪连续超 `45 秒`，或强关抖音冷启后仍连败达第 `4 次`起流失败时，先在原任务内持共享实例 OS 锁**原地重启当前这台 MuMu 实例 1 次**（`shutdown_player` → 静默录播预设 → `launch_player` → 重新应用静音与置底／隐藏窗口模式 → 重新核实在播准入后进房续录），优先保住该实例的抖音登录态且不拆新任务号（退回首页遇弹窗不可读超 `30 秒`则直接进 `locate_target` 清障重进，不重启实例）。
   - **兜底切机与早夭对账解锁**：仅当原地重启当前实例失败或重启后依然连续起流失败时，Worker 才退出将该故障实例置入开机冷却（补齐 `device_offline` 开机资格）；自动分配主播按「同登录偏好健康实例 → 无则兜底借用异类健康空机（保住直播画面）」接力，固定绑定主播（`bound_vmindex`）严格不换机、仅在原机按冷却重试。非绑定「低」优先级主播本场命中 `EXIT_LOGIN_BLOCKED (15)` 后临时允许借用空闲已登录实例（高／中优先级主播需要时照常平滑抢占收回）。取锁确认前早夭进程在确认进程树（含 `Analyzer` 子进程）已彻底退出且 OS 实例锁空闲时自动按启动前失败结案重排，不再死锁 `needs_reconcile`。
2. **取消查房滞留与首次刷 MuMu 的全站停服熔断，补齐主调度与常驻后台协程异常隔离**：
   - 修订 [ADR 0036](0036-query-process-reclaim-isolation-and-upload-control-timeout-contract.md)：滞留未回收查房子进程达 `3` 个时**绝不抛 `fatal_error` 关停主服务或打断任何在录任务**，改为暂停派生新查房子进程（天然封顶不泄漏）、后台持续重试回收并在总览挂系统告警，滞留数降回 `< 3` 自动恢复查房；启动首次刷 MuMu 实例遇非超时报错同样不退出服务，保留待探测态按退避重试（不误判为 `bypass_only`）。
   - `MediaQueue` 与 `_archive_tick` 遇到瞬时 `sqlite3.Error` 或局部未预期异常时仅推迟该项 `due` 重试并记日志，绝不顺着 `future.result()` 击穿主调度线程；`OriginStreamManager._finalize` 与 `SessionDeliveries._run`（含手动单 `gather(..., return_exceptions=True)`）每轮外层统一兜底退避重试，杜绝常驻合卷或全站交付协程静默永久退出。
3. **原始流分级升档冷却、优先级排队与低盘 `2 GiB` 回差自愈**：
   - 高档候选无论首轮还是升档，遇明确不支持的音视频编码或格式（含 FLV 非支持音视频包与 HLS `"TS 无 AVC 视频"`／加密非 TS 列表）本场屏蔽该候选，遇普通连接／超时失败按 `2m → 10m → 30m` 指数退避拉长升档尝试间隔；补齐 `_hls` 分片循环超时续期、手动重开开关的 `permanent_error_code='stopped_by_user'` 自愈与 FLV 音视频头同切免二次丢 GOP。
   - `OriginStreamManager` 并发队列改为优先按 `targets.priority ASC` 再按创建时间排序；低空间 `< 10 GiB` 停拉后，若本场仍在播且同盘可用预算回升至 `>= 12 GiB`，自动开启新 `epoch` 续拉。
4. **伴随凭据 `user/me` 实锤＋单房临时游客保底、批内坏帧隔离与外部锁免覆写**：
   - 维持已实证稳定的 `ws.ping(PushFrame('hb'))` 心跳（不加会误伤安静直播间的收包静默断连看门狗）与 `im/fetch` 防串房校验；纯游客 WS 握手 `401`/`403` 仅强刷匿名游客 `ttwid`、绝不触碰登录凭据；登录态 WS 握手 `401`/`403`，以及 `im/fetch` 或千钻榜连续 `2` 次返回 HTTP `200` 缺游标／业务异常时，统一自动调 1 次 `/webcast/user/me/` 实锤核验——确认未登录才标全站 `credential_invalid` 降级 `collecting_guest`；若 `user/me` 证实账号仍有效，则保持全站凭据 `valid` 不写坏本机文件，仅当前受阻房间临时借纯游客 WS 保底续采并每 `5 分钟` 自动试回登录态。
   - `external_yaml` 读外部 YAML 或只读 `directory.sqlite3`（设 `busy_timeout=3000`）遇瞬时文件锁／`SQLITE_BUSY` 仅重试或暂用内存缓存，绝不持久化覆写本机 `state: invalid`；移除 `manager.py` 包在门禁锁外层的 `5` 处 `asyncio.wait_for`，`10 秒`请求超时仅计拿到门禁锁并完成节拍睡眠后的实际网络耗时；配合 `T151` 多帧合并批处理，在 `_process_ws_frames` 批内逐帧隔离畸形包（防 1 帧坏连坐丢同批其余好帧），次要 `.jsonl` 瞬时错误局部隔离不断开健康 WS，`rank_*_history.jsonl` 补齐断电残行隔离，`pk_parser` 公屏里程碑顶层固定填本房 `room_id`。

## Considered Options

- **模拟器一遇失联或连败就立即退出换另一台空闲实例**：在「一台已登录、一台未登录」的常见双机配置下，会把本来能通过重启模拟器保住登录态的任务过早扔到未登录机上。
- **已登录机原地重启仍坏死后宁可整晚停录也不借未登录空机**：当已登录实例虚拟盘或引擎损坏无法开机时，会导致连游客态本来能正常录下的整场直播画面也完全丢失；两级兜底（「先原地重启保号 → 真坏死再借未登录机保画面」）损失最小。
- **保留 ADR 0036 满 3 个滞留查房进程即关停全站服务**：无人值守夜间停服无外部守护拉起，会让正常在录的多路直播无辜中断；原地停派新进程已能封顶进程数。
- **为伴随 WS 增加固定 90～120 秒无下行消息即断连重连看门狗**：冷清小直播间长时间无人发言／进场属常态，强制重连反而人为制造断连缺口，已按 `douyin_live_lab` 实证否决。
