# mumu_lbcut_tool Context

本项目在录制机上调度多个 MuMu 模拟器实例或以无模拟器旁路模式运行，按主播与直播场次执行录制与伴随采集，并将已归档产物交付给配套上传平台投稿或备份。[架构与职责](docs/设计说明.md#架构与职责)

## Language

### 调度器、任务与实例

**Recording Worker (录制 Worker / 录播执行单元)**:
控制单台模拟器的录制进程，负责进房定位、准入、音视频采集、守护和退出前关闭抖音，不主动查公网开播状态。受调度时向主控交接原片，独立运行时在本地验片。
_Avoid_: 调度器, 主控程序, 录制任务, 元数据探测器

**Session Capture Task (场次采集任务)**:
控制台左侧「任务」页按一位主播的一场直播 `(target_id, session_key)` 统一纳管的多通道任务，一行汇总呈现本场已启用的模拟器录制、原始流旁路录制与伴随采集的实时状态、关键进度、异常原因与清理告警，并通过统一详情查看各通道完整明细（对应 `/api/tasks` 接口）。[库结构升级与按场任务控制台决定](docs/adr/0031-sqlite-v11-write-lock-isolation-and-session-task-console.md)
_Avoid_: 单次模拟器录制尝试, 拆成三行独立任务, 跨场主播监控记录

**Recording Job (模拟器录制任务)**:
调度器在 `jobs` 表中为一次模拟器录制尝试及其全部切片建立的记录（对应 `/api/jobs` 接口）；原任务续录时的断线恢复仍归属同一任务，因此一次任务可包含多代采集和可见空档。同一场直播内因重试、抢占换机或断播复播可包含多次模拟器录制任务，并在控制台归入同一条 `Session Capture Task (场次采集任务)`。
_Avoid_: 直播场次, 场次采集任务, 单次采集, 单个切片

**Orchestrator (调度器 / 调度系统)**:
单台录制机上的常驻主控，负责公网开下播观测、监控目标、本场录制意图、优先级与实例绑定调度、失败重试与重启对账，并通过统一 HTTP 接口向网页和 CLI 提供控制与查询。
_Avoid_: 录播系统, 录屏器

**Instance (录播实例)**:
本机探测到的独立 MuMu Android 模拟器实例，具备独立端口与运行环境；分为允许参与调度的「已启用」和仅供查看的「未启用」两类。
_Avoid_: 虚拟机, 窗口, 手机, 未纳管幽灵行

**Bypass-Only Mode (无模拟器运行态)**:
本机未显式设置 `MUMU_HOME` 且未检测到 MuMu 安装目录时的正常降级运行态：仅运行原始流旁路录制、伴随采集与上传平台，实例池合法保持 0 实例，新建主播默认关闭模拟器并开启原始流，已有开启模拟器的主播保持原配置不篡改并跳过无效排队；与显式配置无效路径、安装残缺或查询报错的「MuMu 环境异常」严格区分。[无模拟器与原始流投稿决定](docs/adr/0034-bypass-only-mode-and-origin-stream-bilibili-submission.md)
_Avoid_: MuMu 环境异常, 强制隐藏模拟器配置, 悄悄篡改已有主播开关

**Logged-In Instance (已登录实例)**:
在控制台「实例」页人工标记为已登录抖音账号的录播实例，与「网页采集凭据」彼此独立；自动分配时优先供「高／中」优先级主播使用，「低」优先级主播平时避让至未登录实例（仅在本场遭遇 `Login Blocked (登录强阻断)` 后临时允许借用空闲已登录实例，不抢占在录任务且在「高／中」优先级主播需要时平滑让位），仅在 Worker 明确识别到账号掉线（`account_expired`）时自动取消标记并告警。[调度与原始流演进决定](docs/adr/0028-instance-binding-priority-preemption-and-guest-origin-stream.md) / [原地重启实例与三通道防断流自愈决定](docs/adr/0041-in-place-vm-reboot-local-query-throttling-and-pipeline-self-healing.md)
_Avoid_: 网页采集凭据, 临时登录引导页, 自动探测登录态

**Recording Pipeline (录制管线)**:
经 ADB 从模拟器内部直接拉取音视频数字流并分装落盘的后台链路，天然隔离各路音频、互不串音。
_Avoid_: 录屏软件, 截屏器, 录像机

### 切片与片号

**Segment (切片视频)**:
一次持续采集中按目标时长在关键帧处分出的独立分段（fMP4），是防断电丢失、逐段质检与录中只读预览的原子采集单元；任务内片号 `segment_index` 用于控制台与事件定位（`T169` 录后合卷演进见 [ADR 0042](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)）。[目录决定](docs/adr/0023-recording-workspace-and-session-directories.md)
_Avoid_: 临时视频, 缓存文件, 录像片段, 录中直接发布的最终场次文件

**Published Segment (正式成片)**:
通过媒体与身份核验并正式发布进场次目录（`001.mp4`…）的不可变标准 MP4，是控制台正式列表、B 站投稿、百度网盘备份与伴随时间轴定位的统一交付单元；正式成片数与可参与整场投稿的片数可以不同（`T169` 录后无损合卷演进见 [ADR 0042](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)）。
_Avoid_: 暂存分段, 待核对原片, 普通中断片, 未封装的 fMP4 原片

**中断片**:
因采集中断而提前结束、保留中断标识的切片，已保存的部分仍可能正常播放；续录、归档、合卷并入与投稿边界见[异常处理表](docs/需求说明.md#异常对录制单片和整场交付的影响)与 [ADR 0042](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)。
_Avoid_: 损坏文件, 录像空档, 待核对原片

**缺音轨**:
录像有可正常播放的视频轨，文件中没有音频轨。音频轨存在但内容安静、音频轨损坏或检查工具暂时无法读出轨道信息，均不属于缺音轨。
_Avoid_: 主播没说话, 静音, 音频解码失败

**Review Clip (待核对原片)**:
归属可核对，但因画面身份存疑、媒体未通过校验或用户主动结束后台复验而保留供人工回看的原片；存入场次 `待核对/` 子目录并配套 `待核对说明.txt`，待核对期间不计入正式成片数、不可安排投稿，合卷时亦不得跨越拼接（[ADR 0042](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)）。
_Avoid_: 正式成片, 损坏垃圾文件, 自动作废片, 跨越坏片硬拼合卷, 录中提前触发重新校验

**Offline Tail Segment (下播尾片)**:
末段出现画面冻结、播放器视频层停播或封装停滞但文件可读，经调度器确认同场自然下播且满足媒体、身份与末尾覆盖条件后认定的场次尾片。
_Avoid_: 普通中断片, 未确认卡顿片

**Recording Workspace (录播工作目录)**:
用户为 MuMu 录播和配套上传平台选定的共享数据根目录，两边各自维护子目录；录像根目录默认在其中，也可单独设在独立录像盘。
_Avoid_: 程序目录, 仓库目录, 录像根目录

**Recording Session Directory (场次目录)**:
按「一位主播的一场直播（以 `(anchor_uid, room_id)` 唯一归口）」归集已归档正式成片、本场伴随互动／榜单档案及本场原始流产物的目录，新场次默认采用 `<YYYY-MM-DD_HHMM>_<room_id>` 命名；同场跨午夜、多次任务尝试或同 `room_id` 短断复播均共用该目录并顺延场内片号。
_Avoid_: 单次录制任务目录, 单日目录, 作品编号, 同 room_id 拆成两个场次目录

**Segment Finalization (切片封口)**:
封装器正常结束一片的写入，并留下该片写完的记录。异常中断也会停写，可能缺少正常封口证据。
_Avoid_: 停写, 通过媒体校验, 正式归档

**切片交接**:
受调度的 Worker 确认停写后，将原片位置、归属和录制过程记录交给主控。中断原片也能交接，交接后由后台继续处理。
_Avoid_: 正常封口, 正式成片, 向上传平台交单

**媒体校验**:
整理已保存的媒体块，检查轨道并实际解码。能否正式归档还取决于封口、画面身份和文件归属等证据。[校验与归档流程](docs/设计说明.md#采集封装fmp4-整理与代际)
_Avoid_: 切片交接, 录全整场, 获准投稿

**后台复验**:
对已经停止写入、因超时或临时占用等原因未完成媒体校验的切片，保留原片并在后台重新核验。复验期间不占用录播实例，切片尚未取得合格结论，不能算成片或断定原片损坏。[切片封口决定](docs/adr/0012-continuous-capture-segment-muxer.md#2026-12-12-补充决定)
_Avoid_: 重新录制, 归档重试, 人工核对

**重新校验**:
用户针对已落盘待核对切片发起的人工复验；复验通过后按原占位号恢复正式成片资格（原本断录的保持中断片属性），不反拆重拼前后已发布成片，也不自动触发补投稿。[历史原片处理决定](docs/adr/0023-recording-workspace-and-session-directories.md#2026-12-12-补充决定) / [录后无损合卷决定](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)
_Avoid_: 重新录制, 自动补投稿, 批量扫描历史录像, 反拆重拼已发布合卷

**原文件不存在或已移动**:
录像所在盘可访问，但在台账登记的位置找不到对应文件。此状态保留历史录制记录，不表明文件已经被删除、损坏或移至某个已知位置。
_Avoid_: 录像丢失, 校验失败, 录像盘不可用

### 采集监测与准入

**AV Drift (音画漂移 / 音画不同步)**:
长时间录制中音频与视频时间轴发生相对偏离的现象，通过音画同步偏移与累积漂移度量。
_Avoid_: 声音延迟, 画面慢放

**Stall Watchdog (卡顿看门狗)**:
结合文件增长与采集流抽帧监控录制健康的守护机制：区分不再有新帧的「画面冻结」与仍有新帧但画面几乎不变的「画面静止」，发现异常时向主线程投递恢复或停止请求。[监测设计](docs/设计说明.md#窗口探针与画面分析)
_Avoid_: 截屏监控, 假死监控, 把画面静止当冻结

**Player Video Stall (播放器视频层停播 / `player_video_stalled`)**:
含视频源流的直播间内，模拟器抖音播放器已停止向独立视频图层（`SurfaceView[...LivePlayActivity](BLAST)`）提交新解码帧，但弹幕、人数或界面动效仍在刷新致 `scrcpy` 持续出帧与文件持续增长的内部卡流状态；复用周期页面探针观测纯视频层 `frame=` 零增长并经短时复查确认，公网查房确认为纯语音房（无视频流候选／显式语音房标记）、缺失图层或读取失败时豁免／静默降级不停录；触发后跳过原地重启采集而强制回首页重进房（短时复发升级强关抖音冷启），并可凭最后涨帧时刻参与下播尾片认定。[冻结检测与视频层停播决定](docs/adr/0013-freeze-detection-from-captured-stream.md#2026-12-21-补充决定t115) / [恢复升级决定](docs/adr/0015-auto-retry-while-live-without-manual-unblock.md#2026-12-21-补充决定t115)
_Avoid_: `scrcpy` 采集冻结 (`video_frozen`), 画面静止 (`static_picture`), 音频静音判停, 仅原地重启采集, 纯语音聊天室占位图层误判

**Pre-flight Content Gate (开录准入门禁)**:
Worker 正式登记切片前结合直播页状态、目标身份和动态画面进行的准入检查，防止在首页、错房或未就绪画面上盲目录制。
_Avoid_: 前置检查, 开工校验

**Login Blocked (登录强阻断)**:
抖音前台停在登录页且 Worker 无法用非登录动作退出的状态；视为无登录基线下的应用状态异常，收尾关闭抖音后按任务退避重试，不隔离实例或等待人工登录（自动分配的「低」优先级主播本场命中后临时允许借用空闲 `Logged-In Instance (已登录实例)` 重试）。
_Avoid_: 登录超时, 账号封禁, 实例隔离

**模拟器内抖音登录失效**:
用户曾在模拟器的抖音客户端登录，后来该登录状态失效，仍可能以游客身份观看直播。这与网页采集凭据失效彼此独立，单凭登录引导或直播面板遮挡无法认定原账号已掉线。
_Avoid_: 登录强阻断, 网页采集凭据失效, 主播下播

**Live Panel Overlay (直播面板遮挡)**:
录制时盖在直播画面上、与直播页同属一条活动记录且持有输入焦点的抖音独立窗口（如资料卡、礼物展馆），不含直播基础窗口内部的浮层。用户主动点开的面板也会触发遮挡标记和自动关闭，单凭遮挡标记无法判断触发原因或认定账号掉线。
_Avoid_: 弹窗, 登录页, 礼物展馆识别

**Segment Quality Flag (切片质量标记)**:
记录切片上出现的问题及疑似起点，供回看和核验。普通画面提示与身份风险的实际影响见[异常处理表](docs/需求说明.md#异常对录制单片和整场交付的影响)。
_Avoid_: 切片作废, 录制失败, 质检不通过

**Pop-up Dismiss Matrix (弹窗消解动作库)**:
Worker 针对开录前干扰页、返回键关不掉的登录引导页及录中居中静态白底内嵌弹窗（经现有录像流灰度小图零截屏触发）使用的非登录白名单安全动作集合（同时匹配节点文案与纯图标 `content-desc`）；录中仅在控件树明文命中白名单时点击关闭，读不到或未命中时静默跳过绝不盲按，开录前不能安全消解时由准入门禁阻断。
_Avoid_: 自动弹窗关闭器, 固定坐标盲点, 暴力破解, 录中高频截屏, 未命中强切重进房

**Worker Lifecycle State Machine (Worker 生命周期状态机)**:
描述单个 Worker 在准备、录制、恢复、收尾与停止终态之间的单向迁移约束，所有退出路径须先经收尾再达终态。[单写者与状态机决定](docs/adr/0008-single-writer-pipeline-action-queue.md)
_Avoid_: 任务状态, 控制循环

**Capture Generation ID (采集代际 ID)**:
采集管线每次新建或重建时递增的编号，用于区分旧监测请求并识别是否重启过采集；正常换片不递增。保留当前直播页重建采集称「原地重启采集」，重新打开目标直播间称「重新进房」。
_Avoid_: 切片代际 ID, 切片序号, 任务批次

**Target Room Identity Verification (目标直播间身份核验)**:
以当前页面的房间号与主播 UID 双重核对目标直播间的机制，结果分为 `VERIFIED`、`MISMATCH`、`UNCONFIRMED` 三类；严格模式禁止用昵称、短号或历史场次替代。
_Avoid_: 房间号匹配, 页面校验

**身份失证**:
录制中曾确认过目标，随后暂时读不到足以确认当前主播和场次的信息。恢复核实后仍保留当时的观察记录；若采集音视频流保持健康且仅因 ADB 瞬时超时未取到页面信息，只记诊断告警与退避重试，不直接掐断录制，也不以此永久标记并把正常录完的合格切片推入 `Review Clip (待核对原片)`。[健康流 ADB 超时豁免决定](docs/adr/0039-origin-lossless-repair-adb-health-exemption-and-hot-room-companion-scalability.md)
_Avoid_: 已确认录错房, 主播已下播, 账号失效, 健康流下因单次 ADB 超时掐录或误转待核对

**身份冲突**:
有效的画面身份检查读到了与目标不符的主播 UID 或场次号。单次明确读到其他主播就有冲突，是否稳定录错房还要分别判断。
_Avoid_: 查询超时, 身份失证, 仅凭昵称变化推断换人

**Worker Diagnostic Log (Worker 诊断日志)**:
面向故障排查的文本运行日志（如设备查询耗时、超时与错误详情），单次查询成功只说明命令执行成功，不代表身份核验通过。
_Avoid_: 任务事件

**Recording Job Event (录制任务事件)**:
Worker 向调度器上报的结构化业务事件流，用于驱动任务状态、切片台账与重启后回放。
_Avoid_: Worker 诊断日志

### 排队、交付与恢复

**Priority Task Queue (优先级任务队列)**:
同一调度器中并发开播主播超过可用实例数时，待派发的模拟器录制任务按主播优先级从高到低排队，同优先级内按先来后到（FIFO）排。日常版与测试版共用实例时的[测试让位](docs/adr/0018-console-instance-selection-and-cleanup.md#2026-12-12-补充决定)不改变日常任务的排队顺序。
_Avoid_: 纯先来后到不区分重要度, 无序抢单

**Instance Binding (固定实例绑定)**:
按主播将模拟器录制绑定到指定编号的 MuMu 实例（允许多主播绑定同一实例），与实例「已启用」状态解耦。绑定主播只使用指定实例而不自动换机；该实例空闲时仍可由自动分配主播临时借用，主人开播时可触发抢占让位。
_Avoid_: 专机永久独占锁, 按实例名称硬绑, 停用实例前强拆解绑

**Streamer Priority (主播优先级)**:
按主播设置的录制优先档位（`高` > `中` > `低`，底层对应 `0 / 1 / 2`，默认 `低`），决定模拟器实例排队先后、无可用空闲实例时的平滑抢占资格、「高／中」对已登录实例的优先选机权，以及原始流旁路并发槽位的排队顺序（不中途抢占已在录原始流）；同档内按先来后到排队且互不抢占。
_Avoid_: 主播等级, 特等／一等／二等, 伴随采集优先级, 原始流带宽配额权重, 同级互抢

**Preemption (抢占让位)**:
由绑定的实例主人（针对临时借用者）、无空闲及无可开机槽位时的更高优先级主播，或无可用及无可开机已登录实例时的「高／中」优先级主播（针对已登录实例上更低优先级的非绑定任务）触发的平滑让位机制；冲突时绑定主人优先于非绑定借用者，同机多绑定及公共池内高优先级优先于低优先级，同级绝不互抢。被抢占任务平滑封口保存已录切片后自动回到队列等待换机续录，不设本场抑制；若后续续录成功且自然下播，交付链路照常自动发单，未能续上至自然下播则转整场待核对。[调度与原始流演进决定](docs/adr/0028-instance-binding-priority-preemption-and-guest-origin-stream.md)
_Avoid_: 强杀 Worker, 人工停止本场, 本场抑制, 测试让位

**切片交付与 B 站投稿**:
MuMu 将已归档成片的路径与投稿清单交给上传平台并关联受理任务号；上传平台负责向 B 站投稿和后续结果核验。[交接边界](docs/adr/0022-per-streamer-session-submission.md)
_Avoid_: 自动删除器, 磁盘监控器, 本地切片轮转

**整场待核对**:
本场自动交单暂停，等待用户核对录像并决定是否投稿。这个状态只描述本场的交付决定，其他合格片仍可保留和回看，后续录制照常进行。
_Avoid_: 待核对原片, 取消本场录制, 全部切片损坏

**Dynamic Failover & Background Boot (动态切机、原地重启、按需开机与闲时回收)**:
受调度的 Worker 在当前实例闪退、ADB 连续失联超时、开录前连续探针／截屏超时、强关抖音后仍连续起流失败，或切换新主播开录前检测到该实例内存冲高／连续开机超长时，先持锁**原地重启当前这台 MuMu 实例 1 次**（重新应用静音与窗口布局并复核在播准入，优先回收高内存并保住当前机器的抖音登录态与任务号）；仅当原地重启当前实例仍无法恢复时，才退出交总调度将该故障实例置入开机冷却，自动分配主播按「优先同登录偏好其他实例 → 无则兜底借用异类健康空机」切换续录，固定绑定实例的主播严格不换机、仅在绑定实例上排队与冷却重试开机。无空闲槽位时后台串行拉起已启用离线实例；在可配置的凌晨闲时窗口内（默认 `03:00～07:00`、连续空闲满 `30 分钟`），全站无就绪排队任务且非隔离测试时，对已启用空闲安卓实例持共享 OS 锁串行自动关机释放内存（保留 `MuMuNxMain.exe` 常驻、不触碰未启用实例），关机后记 `offline / idle_shutdown`，下次开播零退避自动按需拉起（[ADR 0019](docs/adr/0019-scheduler-on-demand-instance-boot.md#2026-12-19-补充决定t98-闲时窗口自动关机回收) / [ADR 0041](docs/adr/0041-in-place-vm-reboot-local-query-throttling-and-pipeline-self-healing.md)）。模拟器录制清晰度通过 `<data_dir>/emulator_config.json` 支持全局默认与单主播覆盖（`720P` 默认 / `1080P`），仅对下次开录或续录生效。
_Avoid_: 暴力无限重启同一坏机, 每次换主播无条件冷启模拟器, 未重启原机就急切跳去未登录机丢登录态, 静态死锁, 人工解封

**Session Suppression (本场抑制)**:
由人工停止本场（统停本场模拟器、原始流与伴随全部通道）或设定总时长正常录满触发，阻止系统在本场自动开录或续录。手动停止后，同一主播、同一场次号（`room_id`）复播仍保持停止，直到用户主动重新开录或进入新场次。
_Avoid_: 失败熔断, 实例隔离, 抢占让位

### 本场录制意图

**Session Recording Intent (本场录制意图)**:
对同一主播、同一直播场次号（`room_id`）持续录制的意愿，可跨越多次任务尝试、抢占续录和断播复播。关闭长期「自动录制」总开关、等待期满或投稿已交单都不取消本场意图（单独关闭模拟器／原始流／伴随通道开关则会立即平滑停止对应通道）；手动「立即开录」按当前已勾选通道建立本场意图，直至用户停止本场、录满设定时长或进入新场次，详见 [ADR 0025](docs/adr/0025-room-id-session-directory-and-merge-grace-window.md)。
_Avoid_: 自动录制开关, 单次 Worker 启动, 本场抑制

### 直播场次与控制台

**Live Room Title (本场直播间标题)**:
用于拼装投稿标题的可选资料，优先冻结本场开录时取得的直播间标题且不被后续改名覆盖，缺失时仅在收尾补查同一场次。
_Avoid_: 主播昵称, 投稿标题, 切片文件名

**Monitored Target (监控目标 / 主播记录)**:
调度器持续跟踪的主播监控对象，与单场直播和单次录制任务相区分，统一挂接「自动录制」总开关以及模拟器录制、原始流录制、伴随采集三个独立采集通道与优先级／实例绑定偏好；移出监控不删历史任务和录像，再次添加同一主播时恢复原记录与 ID。
_Avoid_: 录制任务, 直播场次, 删除录像, 自动录制等于模拟器录制

**Per-Streamer Auto-Submission (主播自动投稿设置)**:
按主播分别保存的整场自动投稿开关、投稿视频源（模拟器录像／原始流／都传）、B 站账号与分区配置，只控制本场收尾后是否交单及收录哪路成片，关闭时录制照常进行。[无模拟器与原始流投稿决定](docs/adr/0034-bypass-only-mode-and-origin-stream-bilibili-submission.md)
_Avoid_: 自动录制开关, 本场录制意图, 单次投稿安排

**Baidu Netdisk Auto-Upload (百度网盘自动上传设置)**:
按主播独立保存的整场网盘备份开关、账号、父目录及「包含伴随／同时备份伴随原始报文（默认勾选）／包含原始流」范围配置，与 B 站自动投稿彼此独立；开启或修改时立即作用于当前尚未下播、未发单且未转待核对的在录场次与后续新场次，不补传已下播历史场次，已尝试发单的原单保持锁定只查回；未勾选「包含伴随」时与伴随采集彻底隔离，不等待也不受伴随异常阻断；发单前仅做最小必要核实，按 `/<父目录>/<本地主播目录名>/<场次目录名>`（父目录末尾同名时防重复嵌套）定好整场目录结构，直接引用原文件整块零复制交付（`网盘交付/<work_id>/` 仅放 `upload.yaml` 清单）。[百度网盘录中生效与伴随隔离决定](docs/adr/0030-baidu-live-session-activation-and-companion-isolation.md) / [伴随原始报文与零复制直传决定](docs/adr/0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md)
_Avoid_: B 站自动投稿, 历史场次补传, 伴随强依赖阻断, 修改已发原单, 多主播场次平铺同一父目录, 1 GiB／1000 文件硬上限, 多层防篡改拦截与伴随临时副本复制

**Control Command (调度控制命令)**:
网页或 CLI 向调度器提交的持久化操作请求；命令受理或完成仅代表调度意图已落库，不代表 Worker 已开录或切片已封口。
_Avoid_: Worker 启动参数, 录制任务, 切片完成事件

**Restart Reconciliation (重启对账)**:
主控重启或任务异常退出后核对遗留 Worker 进程与事件日志的过程：能确认归属的旧进程等待其平滑退出，已退出（含取锁确认前早夭且共享 OS 实例锁确认空闲）的任务补齐事件或按启动前失败结案后继续续录，仅在进程存活超时或锁占用归属不明时转人工对账而不强杀。
_Avoid_: 自动接管旧 Worker, 强杀残留进程, 已死且锁空闲的早夭进程永久锁死

**Orchestrator Console (调度控制台)**:
由调度服务同端口托管的网页操作界面；录制管理页（含主播通道、优先级、绑定实例与纯游客原始流设置）支持局域网免登录访问，B 站／百度网盘账号与投稿设置以及网页采集凭据管理限录制机本机。
_Avoid_: 外部运维面板, 前端直连数据库

### 场次互动与榜单伴随采集

**Session Companion Capture (场次伴随采集)**:
按主播独立总开关启用、并支持全局默认与单主播覆盖按项开关的旁路网页数据采集，绑定直播场次跨单次任务重试运行，涵盖公屏互动（弹幕、进场、礼物／千钻里程碑、关注/分享、粉丝团）、`PK Battle Capture (PK 战局伴随采集)`、千钻排行、34 榜单、30 在线榜（纯游客、不取分值）及仅写入观众归档的点赞游客提取（不写入公屏消息流）；按接口能力自动分流纯游客通道与登录通道（34 榜、30 榜始终纯游客，PK 归游客可用并在有登录凭据时自动补终局百人榜；弹幕 WS 优先接入握手下发的官方白名单边缘节点并在单次预算内顺位回退），异常或凭据失效只记告警与缺口，绝不中断视频录制或阻断自动投稿。[伴随按项开关与游客登录分流决定](docs/adr/0033-companion-selective-collection-and-guest-auth-routing.md) / [多人 PK 与外房观众索引决定](docs/adr/0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md) / [WS 边缘回退与读写解耦决定](docs/adr/0040-ws-edge-fallback-lazy-sealed-read-index-and-companion-pipeline-isolation.md)
_Avoid_: 录制主链路, 单次任务绑定, 把点赞写入公屏消息流, 重型复盘系统, 跨场人物画像库, 写死单一老 WS 节点无边缘回退

**PK Battle Capture (PK 战局伴随采集)**:
伴随采集的独立按项开关能力（归游客可用项，默认开），支持 2～9+ 位主播个人混战与双阵营团战及平台原文玩法识别（巅峰赛／比拼／投票／团战／PK）：公屏 `messages.jsonl` 仅记每局开打／结束进惩罚／惩罚结束里程碑，经去重、防倒退与 1～2 秒节流后的比分轨迹（里程碑／大额跳变／贡献者变动不节流）与助力榜独立落盘 `pk_events.jsonl`；平时零 HTTP 轮询，仅中途进房用纯游客通道单次补查 `/webcast/linkmic/list/`、PK 结束在持有有效登录凭据时自动留存本房 `/webcast/linkmic/battle/ranklist_armies/` 终局百人榜（遇临时失败短间隔补试 1 次、顺带吸收 `anchor_users_map`）并支持在播期录制机本机手动按需查榜，无凭据或补试仍败平滑降级留 WS 前 20 名且不告警、不阻断录制或网盘交付。[多人 PK 与外房观众索引决定](docs/adr/0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md) / [大热房伴随瘦身决定](docs/adr/0039-origin-lossless-repair-adb-health-exemption-and-hot-room-companion-scalability.md)
_Avoid_: 周期轮询 PK 接口, 9 人局循环连查 9 次登录接口, 把高频比分与百人榜写入公屏消息流, 局域网触发本机登录查榜, 游客直连 WS 替代登录录播, 因终榜失败阻断或告警网盘备份, 无节流写入未排序重复或倒退比分帧

**Guest Fallback Capture (纯游客降级采集 / `collecting_guest`)**:
本场伴随配置启用了需登录项（礼物／千钻里程碑或千钻排行），但本机缺少有效网页采集凭据、凭据经实锤失效（HTTP `401`/`403`，或登录态 WS 握手 `401`/`403` 及 `im/fetch`／千钻榜连续 HTTP `200` 业务异常经 `/webcast/user/me/` 核实掉线），或单房间登录链路连续受阻但 `/webcast/user/me/` 证实全局凭据仍有效（此时全站凭据保持 `valid`，仅该受阻房临时借纯游客 WS 保底并定时试回登录态）时自动切入的保底采集状态：暂停当前房需登录项并改用纯游客通道续采其余互动、点赞游客、34 榜与 30 在线榜，保留对应告警或 `credential_degraded` 缺口，凭据恢复或试回成功后自动回升；与主动关闭全部需登录项后正常处于 `collecting`（「纯游客模式」、零凭据告警）相区分。[伴随按项开关与游客登录分流决定](docs/adr/0033-companion-selective-collection-and-guest-auth-routing.md) / [原地重启实例与三通道防断流自愈决定](docs/adr/0041-in-place-vm-reboot-local-query-throttling-and-pipeline-self-healing.md)
_Avoid_: 主动纯游客模式, 凭据失效全停伴随, 游客通道静默借用登录凭据, 单次半包或单房受阻盲判全站凭据永久失效

**Rank Change Snapshot (榜单变更快照)**:
定期拉取千钻排行（`paygrade_seats`）、34 榜单（`audience` `rank_type=34`）或 30 在线榜（`audience` `rank_type=30`，纯游客且不取分值）时，34／30 榜单次快照先按无冲突 `webcast_uid` 整合去重（保留高分／前排行原 `rank` 与分值，互补有效 `uid`/`sec_uid`、有效真名与等级，不重排 `rank`；原始未改 HTTP JSON 另存于 `伴随数据/raw/`），仅在**整合去重后的上榜人员名单集合**相比上次成功结果发生变化时（包括 1 进 1 出换人，忽略名次、分值文案和在线状态波动）追加保存历史记录及对应原始 HTTP 响应，与「最新榜单」分别维护（30／34 榜历史采用去空字段的周期关键帧＋增量补丁纯文本 JSONL，千钻榜历史去空保持完整快照；播期最新榜免 `fsync` 仅封口刷盘）；读层复用同一规则做同场跨快照回填并保留历史现场名与双显真名，拉取失败保留上次成功结果，快照不代表完整在线名单或精确消费金额。[第 4 批伴随演进决定](docs/adr/0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) / [伴随按项开关与游客登录分流决定](docs/adr/0033-companion-selective-collection-and-guest-auth-routing.md) / [榜单整合与匿名马甲隔离决定](docs/adr/0035-rank-webcast-uid-consolidation-and-mystery-alias-isolation.md) / [伴随瘦身与隔离决定](docs/adr/0038-companion-delta-rank-history-per-streamer-visitor-index-and-transport-isolation.md)
_Avoid_: 无脑定时覆盖, 按分值或名次微调刷屏, 落盘保留同场号未整合双行, 改写平台原始名次序号, 全量在线名单, 礼物消息累加代替榜单

**Companion Raw Archive (伴随原始报文归档)**:
按全局伴随设置开关（默认开启）随场次存放在 `<场次目录>/伴随数据/raw/` 下的无凭据原始下行报文归档，涵盖流式分块 `gzip` 压缩的 WebSocket 原始二进制帧（含初始化响应、点赞与未解析消息）、上榜人员集合变动时的榜单原始 HTTP JSON 及 PK 双通道 HTTP 原始响应（`pk_http_NNN.jsonl.gz`）；按续播段次编号只读落盘、封口后永不追加，绝不落盘 Cookie、请求头或签名 URL，写入失败仅记告警不阻断录播或业务伴随，并支持通过百度网盘独立子选项（默认勾选）直接引用原件上传。[第 4 批伴随演进决定](docs/adr/0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) / [多人 PK 与外房观众索引决定](docs/adr/0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md)
_Avoid_: 保存本机 Cookie 或请求头, 覆盖或向已封口旧段追加, 写入失败阻断录制

**Web Collector Credential (网页采集凭据)**:
仅在录制机本机配置并保存于工作目录（不进 Git）的抖音网页登录 Cookie，支持本机粘贴、导入或只读引用同机 `douyin_live_lab` 凭据 YAML／账号目录库（外部文件或只读库遇瞬时锁争用时仅重试不覆写本机失效态）。仅在场次伴随采集启用需登录项（礼物／千钻里程碑或千钻排行）时使用；34 榜、30 在线榜（不取分值）与纯游客直连 WS 均不携带登录凭据且绝不静默回退登录，与游客通道物理隔离 HTTP 连接池并彻底禁用自动 CookieJar（换凭据或 `401`/`403` 失效时重建登录连接池），仅在进程内与游客通道双向共享 `429`/`503` 冷却；原始流旁路录制不借用，和模拟器内抖音登录状态彼此独立。[伴随按项开关与游客登录分流决定](docs/adr/0033-companion-selective-collection-and-guest-auth-routing.md) / [伴随瘦身与隔离决定](docs/adr/0038-companion-delta-rank-history-per-streamer-visitor-index-and-transport-isolation.md)
_Avoid_: 模拟器登录态, 游客 ttwid, 主播账号, 原始流登录凭据, 34 榜或 30 榜默认使用登录凭据, 登录与游客共用自动 CookieJar 连接池, 外部文件瞬时锁占用误覆写本机失效, 进 Git 配置

**Session Merge Grace Window (合场静默等待期)**:
确认自然下播且本场切片核验完成后，为避免短断复播拆场或拆卷而暂缓收尾合卷与自动交单的等待窗口；人工停止、录满总时长或换场不等待，到期后能否合投仍取决于投稿清单是否已冻结，详见 [ADR 0025](docs/adr/0025-room-id-session-directory-and-merge-grace-window.md) / [ADR 0042](docs/adr/0042-simulator-post-session-lossless-volume-consolidation.md)。
_Avoid_: 下播确认等待, 阻塞释放模拟器实例, 延迟录中切片核验

**投稿清单冻结**:
录播端已保存本次投稿安排，锁定了录像片段、顺序和账号。冻结后即使上传平台尚未受理，也不能把续录片追加到原单。
_Avoid_: 等待期满, 开始核对, 上传平台已受理

**Room Companion View (房间数据视图)**:
控制台用于只读可视化查看「场次伴随采集」档案及通过 `Annual Visitor Index (自然年观众索引库)` 执行轻量跨场观众检索的页面视图：单场视角按 `(target_id, room_id)` 归口呈现互动趋势、去重折叠连击后的估算互动明细、千钻/34/30 榜单变更对比（30 榜纯游客采集，隐藏无意义分值）与切片时间区间对照；列表页对已封口历史场次直接复用台账记录而不逐条扫盘，已封口场次首次点开回看后在工作数据目录（`companion_cache/`）按需保存受容量上限淘汰的可丢弃单场读索引（与场次录像目录权威 `.jsonl` 物理隔离、不随百度网盘上传），跨场视角可按昵称、曾用名或稳定账号键反查某观众出现过的全部场次并一键跳入对应单场；支持局域网只读查看，展示的估算钻数不等同平台结算报表。[房间数据读模型决定](docs/adr/0026-room-companion-visualization-read-model.md) / [第 4 批伴随演进决定](docs/adr/0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) / [伴随按项开关与游客登录分流决定](docs/adr/0033-companion-selective-collection-and-guest-auth-routing.md) / [封口场次按需读索引与读写解耦决定](docs/adr/0040-ws-edge-fallback-lazy-sealed-read-index-and-companion-pipeline-isolation.md)
_Avoid_: 重型跨场营收统计库, 主播历史总榜, 平台精确营收报表, 单次任务视图, 把单场派生读索引写进场次录像目录

**Annual Visitor Index (自然年观众索引库)**:
按主播与场次开始时间对应的自然年分卷维护在工作数据目录（`visitor_index/<target_id>/visitors_YYYY.sqlite3`，`PRAGMA user_version = 2`）下的可重建轻量检索索引，在场次封口导出 `visitors.jsonl` 时一次性批量写入，保存按有效 `uid`/`sec_uid` 归并的人物花名册（最新昵称、`nick_lower` 覆盖索引、仅存真实历史改名的曾用名、已知财富等级）、本监控主播场次打卡记录（`session_appearance`，含本房主播侧非匿名 PK 贡献者；移出单场 `webcast_uid`，回看旧场次遇蒙面行时按需懒读本场 `visitors.jsonl`）及独立分表的外房 PK 出场记录（`pk_external_appearance`，记录对面主播侧非匿名 PK 贡献者、对面主播与分值／排位，与本房场次计数彻底分开，不混入单场游客列表且不把对面粉丝团混作本主播粉丝团）；跨场搜人默认仅检索来过本方监控主播的观众并支持一键切换包含纯外房 PK 观众（全局不限主播时合并现存主播年库，支持按单主播或按年重建），各场次目录内的 `visitors.jsonl` 与 `pk_events.jsonl` 仍为权威原档，既无有效 `uid` 也无有效 `sec_uid` 的纯神秘人及 `uid=111111` 匿名位绝不跨场合并。[第 4 批伴随演进决定](docs/adr/0032-companion-raw-archive-annual-visitor-index-and-direct-baidu-delivery.md) / [多人 PK 与外房观众索引决定](docs/adr/0037-multi-anchor-pk-companion-capture-and-external-visitor-index.md) / [伴随瘦身与隔离决定](docs/adr/0038-companion-delta-rank-history-per-streamer-visitor-index-and-transport-isolation.md)
_Avoid_: 跨场营收统计库, 取代 `visitors.jsonl` 的主存, 录像根目录内年库, 把单场 `webcast_uid` 塞进年库或另建全量映射表, 按单场号或 111111 跨场拼匿名人, 直播中高频抢写年库, 把外房 PK 观众混进本场游客统计

**Platform Anonymous Alias (平台匿名马甲)**:
带有平台显式神秘人／匿名标记（`mystery_man = 2` 或 `is_anonymous = true`）、脱敏掩码（如 `***`）或任意前缀占位隐身形态（不限 `dou+数字`、`王者...` 等前缀，统一以占位账号 `id/sec_uid = 111111/0/-1` 或平台隐身头像 `webcast/private/` 物理信号判定；普通实名观众仅隐藏荣耀等级图标不误判为占位隐身）的现场昵称；仅作当条记录的现场展示名（`display_name`），严禁写入本场游客档案与自然年观众索引库的真实昵称（`nickname`）主槽位。携带有效 `uid`/`sec_uid` 时照常关联账号并在页面双显已知真名；占位隐身在业务与前台醒目标示上与神秘人同类，房间整体匿名导致的 `is_anonymous = true` 仅隔离不覆写真名、不在前台逐人高亮强调。[榜单整合与匿名马甲隔离决定](docs/adr/0035-rank-webcast-uid-consolidation-and-mystery-alias-isolation.md)
_Avoid_: 仅靠封闭前缀白名单（如只认 `dou+数字` 漏掉 `王者...`）, 用马甲覆盖真实昵称, 与榜单隐藏展示混为一谈, 在匿名房逐人高亮「匿名」干扰视线

**Rank-Hidden Entry (榜单隐藏展示 / `is_hidden`)**:
榜单接口行级 `is_hidden = true` 标记，实测对应非神秘人普通账号在榜单中隐藏分值或头像的展示状态，其原包仍可明文返回真实 `uid`、`sec_uid` 与非脱敏真实昵称；与 `Platform Anonymous Alias (平台匿名马甲)` 独立区分，不因该标记屏蔽普通明文真名入档，控制台以独立醒目标签「榜隐」标识。[榜单整合与匿名马甲隔离决定](docs/adr/0035-rank-webcast-uid-consolidation-and-mystery-alias-isolation.md)
_Avoid_: 等同真神秘人或占位隐身, 整行丢弃或一刀切屏蔽真实昵称

### 原始流旁路录制

**Origin Stream Capture (原始流旁路录制)**:
按主播独立开关并配置期望清晰度区间（覆盖原画／1080P／720P／540P／标清，区间内从高到低、区间外先升档后降档保底，统一剔除档位或 URL 参数标记的纯音频流）、绑定直播场次并在调度侧按 `Streamer Priority (主播优先级)` 排队旁路拉取抖音原始直播流的能力；不占用录播实例，全程仅复用免登录游客查房、不借用网页采集凭据，在播期间低频持续重连不提前放弃，录中发现更优可用画质时平滑升档切回（高档遇不支持编码本场屏蔽、普通连接失败按指数退避冷却升档），低空间停拉后若本场仍在播且可用空间回升跨过回差水位可自动开新代次续拉，异常绝不中断模拟器录制或未选原始流的 B 站投稿。成片按约 3 GiB 分卷无损整理为标准 MP4 存入场次 `原始流/` 目录，可独立或与模拟器成片一并参与 B 站自动／手动投稿及百度网盘自动上传。[原始流旁路录制决定](docs/adr/0027-origin-stream-bypass-capture.md) / [纯音频流 URL 兜底决定](docs/adr/0040-ws-edge-fallback-lazy-sealed-read-index-and-companion-pipeline-isolation.md)
_Avoid_: 模拟器录制管线, 伴随采集, 单次录制任务, 强绑实例录播, 借用登录凭据拉流, 误选纯音频流, 高档坏流固定短周期反复切断正常低档流

**Origin Stream Volume (原始流分卷成片)**:
由原始流旁路录制经无损修复（含成对倒带重播同卷择优消重与无重复包时钟归零顺延拼接）、严格按时间顺序仅合并相邻且编码参数兼容的原始段（单卷约 3 GiB 上限，绝不跨段打乱时序）并校验通过后发布到场次 `原始流/` 的标准 MP4，与场次根目录下的模拟器 `Segment (切片视频)` 彼此独立，可按主播设置或人工选择参与 B 站多 P／单卷投稿及百度网盘备份；收尾或探测失败的原始 `.flv` 源段永不自动删除，可在任务详情页手动触发「重试合卷」（成功发布不自动改写已冻结或已发投稿／网盘单）或在本机确认后执行「清理源段」（记为人工已清理且不阻断百度备份）。[无模拟器与原始流投稿决定](docs/adr/0034-bypass-only-mode-and-origin-stream-bilibili-submission.md) / [原始流无损修复与人工处置决定](docs/adr/0039-origin-lossless-repair-adb-health-exemption-and-hot-room-companion-scalability.md)
_Avoid_: 模拟器切片视频, 临时 FLV 碎片, 跨段跳合拼接包, 遇短窗倒带拆碎分卷, 整场单文件合并包, 后台自动删除失败源段
