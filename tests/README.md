# 测试入口

| 检查 | 运行目录 | 命令和条件 |
| --- | --- | --- |
| 文档链接 | 仓库根目录 | `py -3.11 scripts/check_docs.py`，只需 Python 3.11 标准库和 Git。[覆盖范围](../docs/README.md#文档维护与检查) |
| Python 测试 | 仓库根目录 | 使用已安装 `requirements-test.txt` 的 Python 3.11，按下节命令配合仓外 `--basetemp` 运行 pytest |
| 前端测试 | `web/` | 首次或依赖变化后 `npm ci`，再用 `npm test`（已用 Node 24 / npm 11 验证） |
| 前端类型检查与构建 | `web/` | 只查类型用 `npm run typecheck`。需要生产包用 `npm run build`，已包含类型检查 |
| 制包 ZIP 小样本 | 仓库根目录 | 定向运行 `tests/test_portable_build.py`。后端全量测试已包含此文件 |

三个 GitHub 工作流用于拉取请求或推送到 `main`：[文档工作流](../.github/workflows/docs-check.yml) · [前端工作流](../.github/workflows/web-check.yml) · [制包工作流](../.github/workflows/portable-zip-check.yml)。

## 台式机隔离测试

在 win250 上，每次只在 `D:\test` 或 `E:\test` 下新建独立目录，避开 `D:\lb`、`D:\mumuCut` 和 `E:\mumuCut`。F 盘是固态硬盘，禁用作测试盘，测试包、解压文件、运行库、日志、临时文件和录像都放在本轮目录。确需复用 F 盘停用库时，按授权离线只读复制，启动前核对副本和私有存储路径均指向本轮目录。

日常版运行时使用独立空闲端口、独立部署和共享实例锁，遵循日常优先让位。对日常版 8000、8765 只做获准的只读核查。下文要求独占默认端口的测试应在满足该条件的测试机执行，禁止为此停止日常版。

跨机实机测试统一采用「**GitHub 拉取基线 ＋ 开发机传轻量增量包 → 台式机原地出包**」的低流量方式，不在开发机与台式机之间上传或回拉百兆级整合候选 ZIP 及 `.mp4`/`.flv` 媒体文件：

1. **台式机持久化构建底座**：在 `D:\test` 或 `E:\test` 下的独立共享构建目录（如 `E:\test\mumu_build_shared\`）保留 Git 工作树，并利用台式机自身宽带或台式机本地既有已验成品备齐不变的构建依赖（嵌入式 Python、`wheelhouse`、固定媒体与采集工具、上一版整合成品或上传包）。
2. **代码同步（GitHub 拉取 ＋ 增量包补齐）**：台式机工作树先从 GitHub 拉取已推送的远端基线提交；若本次测试包含尚未推送远端的本地改动，开发机仅向台式机传输相对该基线的轻量 `git bundle` 或纯跟踪源码增量包（不含 `__pycache__`、`node_modules`、`web/dist`、凭证或临时产物）。
3. **原地正式出包与回执留证**：在台式机工作树运行[便携包构建脚本](../scripts/README.md#制作-windows-录播便携包)生成新候选号正式 `-combined.zip`，解压至本轮独立测试目录完成随包自检、短测与同包长测（获准换版时直接复用台式机本地这份已验候选包）；开发机仅拉回 `release.json`、校验清单与测试结果 JSON 存入本机仓外临时目录留证。

## 后端测试

在仓库根目录、Python 3.11 环境中安装 `requirements-test.txt`。Windows 子进程与信号测试仅在 Windows 运行；真实媒体夹具使用与产品相同的固定 Gyan FFmpeg/ffprobe 9.0.2（部署见[运行说明](../docs/运行说明.md#固定媒体工具部署)），缺失时明确失败，不从 PATH 替代或跳过。

每次执行请创建独立的仓外临时目录（避免 `--basetemp` 清理既有产物）：

```powershell
py -3.11 -m pip install -r requirements-test.txt
$Dev = Join-Path (Split-Path (Get-Location).Path -Parent) 'mumu_lbcut_tool_dev'
$Batch = 'console-tests-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
$TestRoot = Join-Path $Dev ('mumu_lbcut_tool_tmp/' + $Batch)
New-Item -ItemType Directory -Path $TestRoot | Out-Null
py -3.11 -m pytest tests -q -p no:cacheprovider --basetemp "$TestRoot/work" --junitxml "$TestRoot/results.xml"
```

定向回归时将命令中的 `tests` 替换为相关文件，例如 `tests/test_recording_resume_tail.py`。按改动涉及的场景选取用例，专项方案有明确验收要求时按方案执行。

| 领域 | 测试文件 | 验证边界 |
| --- | --- | --- |
| 文档与制包 | `test_doc_links.py`、`test_portable_build.py`、`test_portable_settings.py` | 仓内 Markdown 链接与锚点；整合 ZIP 逐文件核对、伴随依赖锁定与白名单；便携包工作目录指针、录像盘与硬链接校验 |
| 调度与控制台核心 | `test_console_api.py`、`test_console_controls.py`、`test_scheduler_integration.py`、`test_quality_delivery.py` | FastAPI 参数与响应契约、分页筛选、北京时间统计、告警、桌面定位、日志尾部、静态托管；真实 SQLite 本场意图、失败退避、命令原子性与幂等、跨来源迟到观测、强制 `event_id` 去重与迟到质量回标 |
| 控制台进程与查询隔离 | `test_console_browser.py`、`test_console_lifecycle.py`、`test_console_query_process.py`、`test_real_process_delivery.py` | 浏览器就绪打开与关闭守卫；Windows 宿主端口/锁冲突、信号回收与 8 槽查询进程 Job Object 隔离；分阶段阻塞、IPC 截断、跨用途 MRU 共享复用与超时归零回收；真实 Worker 句柄、事件回放与 SQLite 故障恢复 |
| 切片归档与上传交接 | `test_recording_archive.py`、`test_archive_retry.py`、`test_segment_uploads.py`、`test_session_deliveries.py`、`test_room_merge_window.py` | 真实调度开停和复播、跨午夜归口、独立归档重试、连续片号与待核对说明。覆盖 0、300、600 秒、迟到核对、冻结前后合投和补录、换账号、派发与查回、分 P 顺序及原单保护 |
| 场次伴随采集 | `test_companion_capture.py`、`test_companion_rooms_api.py`、`test_t134_pk_companion.py`、`test_t136_t139_companion_perf_and_isolation.py`、`test_t140_t141_pk_and_activity_perf.py`、`test_t144_visitor_workbook_perf.py` | 协议签名和解码、10 项开关、双通道物理隔离、榜单增量关键帧、PK 排序去重／防倒退／节流与增量投影、增量活跃度索引、临时游客工作库调优与空 PK 跳过、每主播自然年观众库与本机目录边界 |
| 原始流录制与交付 | `test_origin_stream_*.py`、`test_t142_origin_manual_recovery.py`、`test_baidu_deliveries.py`、`test_baidu_partial_backup.py`、`test_portable_build.py` | 查房隔离、选流与重连、FLV/HLS 边界、真实子进程封卷（含静音重复 AAC 时钟复位、合法视频重复 PTS、音频小幅 DTS 抖动无损修复）与失败源段永不自删／手动重试合卷／本机清理联动网盘核验、跨目录锁、低空间让位与崩溃恢复。新包另做[嵌入式自检](../scripts/README.md#制作-windows-录播便携包) |
| 离线混压与浏览器性能护栏 | `test_t145_stress_and_sqlite_guards.py`、`test_t146_browser_interaction_perf.py`、`test_t143_adb_timeout_exemption.py` | T145 双档离线热房并发读写压测（默认快速档 2 万消息／5 千人；设 `MUMU_HEAVY_STRESS=1` 升级为 20 万消息／5 万人／20 局 PK／3 房并发）、零 `ANALYZE` 冷库 SQLite `EXPLAIN QUERY PLAN` 与 WAL 写放大守卫；T146 Python Playwright + 无头 Edge 真实 `web/dist` 页面互动性能护栏与 `scripts/patrol_hot_room_console.py` 实机拟人只读巡检脚本冒烟；T143 健康流 ADB 超时豁免与防抖正反故障注入 |
| 录制交接、后台复验与实例让位 | [test_recording_handoff.py](test_recording_handoff.py)、[test_media_queue.py](test_media_queue.py)、[test_instance_priority.py](test_instance_priority.py) | 慢片不挡后片、真实双轨素材、文件持有与进程回收、重启续办、跨进程抢锁与日常优先。实机步骤见[交接与让位回归](#录制交接后台复验与实例让位) |
| Worker 生命周期与恢复 | `test_worker_cli.py`、`test_worker_controller.py`、`test_worker_state_machine.py`、`test_worker_lifecycle_state.py`、`test_worker_events.py`、`test_worker_cleanup.py`、`test_worker_startup_gate.py`、`test_recording_resume_tail.py`、`test_t26_recovery.py`、`test_task_diagnostics.py` | CLI 参数与合法身份校验；状态机单向迁移、有界告警队列与退出顺序；stdout 断管切日志补账；收尾强制关闭抖音边界；开录三轮窗口门禁；受调度时原任务断线续录、回房首帧失败重试、独立 Worker 恢复次数上限、60 秒下播尾片；诊断日志按分钟汇总与实时开关 |
| 导航、身份与画面监测 | `test_room_locator.py`、`test_worker_navigator.py`、`test_navigation_budget.py`、`test_identity_stability.py`、`test_runtime_identity.py`、`test_preflight_gate_popup.py`、`test_live_surface_probe.py`、`test_worker_watchdog.py`、`test_stream_monitor.py`、`test_continuous_and_overlay.py` | 目标定位与资料页回退、共享总预算、双标识稳定复核与冲突宽限；运行期 10 秒周期只读身份核验与风险区间回标；弹窗白名单安全消解；窗口焦点/首页 1.5 秒复查与面板遮挡关闭；看门狗分级动作与录像流冻结/静止/低帧率判定 |
| 真实媒体与传输 | `test_pinned_media_tools.py`、`test_segment_integrity.py`、`test_aac_without_keyflag.py`、`test_continuous_real_transport.py`、`test_stream_monitor_media.py` | 固定 FFmpeg/ffprobe 校验；fMP4 无重编码整理与双轨首尾解码；无关键帧标记 AAC-LC 逐包与 DTS 校验；真实 Windows 命名管道传输、总时长封口与分析进程重建 |
| 设备工具与辅助脚本 | `test_config.py`、`test_dep_manager.py`、`test_mumu_client.py`、`test_adb_target_matcher.py`、`test_ui_dump_runtime.py`、`test_scrcpy_probe.py`、`test_worker_executor.py`、`test_cwd_isolation.py`、`test_instance_lock_multiprocess.py`、`test_room_resolver.py`、`test_worker_resolver.py`、`test_script_safety.py`、`test_script_worker_process.py`、`test_recovery_capture_check.py`、`test_longrun_recovery.py` | 路径发现与隔离、scrcpy 安装锁、MuMu 实例映射与开机重试、32 位 UIAutomator、进程树回收、子进程工作目录隔离、跨进程实例 OS 锁、游客签名状态解析、维护脚本预览安全边界与验收回放脚本判定 |

人工桌面验收浏览器启动时，可通过夹具 `tests/fixtures/console_host.py` 显式传入 `--open-browser --browser real --static-root <已构建前端目录>`（设备仍为空闲替身）。

### 百度网盘与伴随历史核对

按上文隔离命令选 [百度整单](test_baidu_deliveries.py)、[部分备份](test_baidu_partial_backup.py)、[原始流交付](test_origin_stream_delivery.py)、[生命周期](test_origin_stream_lifecycle.py) 和 [合场](test_room_merge_window.py)。使用真实双轨夹具、v9 临时库、伴随写者与进程内假平台。旧版 v7、v8 库须拒开且逐字节不变。覆盖首片授权、复播与拆场、只传视频、原号隔号、合格中断片、可信空取消、无视频拒单、10 GiB 底线、发单前换件、原键查回、结案与延迟释放。

短轮用受控时钟模拟首轮 2 小时。超时和读写耗尽按已确认的终态注入，结合 [源段存储测试](test_origin_stream_storage.py) 检查进程回收与留源。确认清单、文件身份、实际目录数、批次状态和原件。已恢复的 1.677 秒断线与末段 10 秒未重连均须逐件核对封口快照。单测不连接网盘，不代替整合包实机上传。

[伴随采集](test_companion_capture.py)、[游客](test_companion_visitors.py) 和 [历史修复](test_companion_repair.py) 覆盖短等锁、跨房间推进、5／15／60 秒退避、代次变更及补导。前端用 [主播弹窗](../web/tests/session_posting.test.ts)、[上传接口](../web/tests/upload.test.ts) 和 [嵌入页](../web/tests/upload_panel.test.ts) 检查备份缺口、平台结果、原单提醒和本机权限。

检查闲时查询计划和写库、请求计数。交付后逐字节比较原件，确认只有四份追加文件及不支持硬链接时的副本需要复制。进程内回包只能验证录播端，不能代替随包 Worker 执行或真实账号验收。

### 起播与验片

[FLV 流](test_origin_stream_media.py) 和 [录制运行时](test_origin_stream_runtime.py) 用合成包覆盖 9 包 AAC 先到、首个 AVC 配置、伪关键帧、真 IDR、变头与满卷保护边界。崩溃后核对空头清理和非空孤音频留源。[原始流收尾](test_origin_stream_finalizer.py) 分别检查普通解码真实出帧和空轨拦截、参考帧修补白名单、严格全解码、时间戳及载荷一致性。[模拟器验片](test_segment_integrity.py)、[录音](test_recording_audio.py) 和 [复验队列](test_media_queue.py) 覆盖变帧率首尾、纯视频副本和身份异常。实机原包回放、真实录中合卷及自然下播另行验收。

### 重试与性能回归

改动重试或高频检查时，先用已有日志和用例定位重复工作。在相同输入和负载下比较有疑问的环节。模拟调用次数能说明重复范围，实际耗时和资源占用要靠实测。以下按改动选择，缺少对应断言时就近补入已有测试。

| 改动 | 重点核对 |
| --- | --- |
| [整场交单](test_session_deliveries.py) | 让末片探测超时后恢复，统计前面未变片的重复探测。条件不变时只交一单。等待期间替换文件、换账号或收到迟到身份风险时，旧结果不能放行原清单 |
| [归档重试](test_archive_retry.py) | 同一故障持续多轮时，核对重复查盘、写入和任务数。解除故障后确认保留原片号、只补办一次，且安全续录不受阻 |
| [后台复验](test_media_queue.py) | 卡住一片时检查后片能否按时交接、归档，停录后实例能否释放。只剩清理失败时核对已验成片没有重验 |

## 前端测试

在 `web/` 目录按[控制台网页说明](../docs/运行说明.md#控制台网页)准备依赖，再按[测试入口](#测试入口)选择测试、类型检查或构建。定向运行时可指定文件，例如 `npm test -- tests/rooms.test.ts`。

| 改动 | `web/tests/` 下的用例 | 重点核对 |
| --- | --- | --- |
| 接口与命令 | `client.test.ts`、`commands.test.ts`、`labels.test.ts`、`format.test.ts` | HTTP 错误、命令轮询与去重、未知原因和格式化 |
| 实例、任务与切片 | `instances.test.ts`、`jobs.test.ts`、`job_identity.test.ts`、`quality_flags.test.ts`、`segments.test.ts` | 实例筛选、恢复原因、身份风险和完整性、质量提示、切片定位与复验 |
| 伴随采集与房间数据 | `companion.test.ts`、`rooms.test.ts` | 凭据隔离、图表与空档、定位、观众筛选、暂停、收尾中复播、最后一次刷新和第 101 场 |
| 投稿与上传平台 | `session_posting.test.ts`、`upload.test.ts`、`upload_panel.test.ts` | 账号、片单和合场倒计时、单片上传、本机权限、面板切换与迟到响应 |

组件测试使用 jsdom 与接口替身，不替代录制机真实桌面操作、跨设备网络连通或真实手机布局验收。

## 实机验收与专项复验

自动化测试不启动真实 MuMu，也不读取旧运行库。实机前核实目标授权、实例编号和共享锁，使用独立数据和录像目录。交付测试包按[出包和同包验收约定](../AGENTS.md#实施与验证)执行。

- **正常录制。** 事先写清本轮通过条件。按原条件核对任务、实际换片、文件归档及 ffprobe 探测和 ffmpeg 解码结果。
- **故障恢复。** 先写清预期影响。保留故障前后的原片与事件证据，追到同场恢复后真正出片。涉及交单时再查原单的受理结果。用[异常处理表](../docs/需求说明.md#异常对录制单片和整场交付的影响)核对现行行为，改动后的预期以已确认的验收标准为准。
- **结果记录。** 原始断言失败、故障专项结果、让位中断和未遇到的条件分开记录。补充核验保留原判定，不将不同轮次拼成一次完整长测。仍需跟踪的缺项记入[待办](../docs/待办.md)。

### 实机选房参考名单

[样本名单](fixtures/sample_rooms.json)仅提供候选入口。联网前先按本次授权在本地筛选，剔除明确排除的房间、同一被排除主播的其他入口和无法确认是否获准的条目。把可查询的条目按[脚本输入格式](../scripts/README.md#选房名单输入)另存为仓外本批次目录中的 `allowed-rooms.json`。没有可用条目时跳过选房，继续离线验证。

在仓库根目录运行，`$TestRoot` 指向本批次目录。命令先检查输入格式，再联网查询名单中的每个入口。只需本地预览时省略 `--execute`。

```powershell
$Rooms = Join-Path $TestRoot 'allowed-rooms.json'
py -3.11 scripts/scan_samples.py --input $Rooms --execute
```

核对返回的主播 UID 和本次场次号，只在获准录制的目标上开录。

### 上传面板并发与互动重送

1. 用 `test_segment_uploads.py`、`test_companion_capture.py` 验证证书首次并发初始化、取消隔离、超时恢复和独立请求。用 `test_companion_rooms_api.py` 和 `web/tests/rooms.test.ts` 核对采集数、有效互动、无编号、连击、增量追加、不可读档案与筛选分页。
2. 在可独占 8000、8765 的测试机启动同包控制台和隔离上传 API。单测首次打开，再让伴随持续处理可复现输入。先采 30 秒对照，再每 3 秒用 3 个独立连接并发打开面板，共 10 轮。每 100 毫秒查一次系统状态，记录慢请求、回执和缺口。只重启本轮隔离上传端，验证离线、换部署拒绝和原部署恢复。用合成素材复验单片、整场丢回执后按原键查回，禁用投稿执行。
3. 对真实重连档案先只读核实重复原行，再逐条核对保留项、连击、估算钻数、进场、时间桶和录像定位。在实录机另用隔离端口、共享实例锁核对同包实录与收尾计数。桌面及窄屏检查两项数字均可读。

### 上传平台换版验收

准备空闲的 Windows 测试机、专用工作目录与两份网页入口脚本文件名不同的兼容测试包（同一用户便携包共享启动锁，旧包与候选包先后使用 `http://127.0.0.1:8000` 与 `http://127.0.0.1:8765`；从源码制作候选页面见[运行说明](../docs/运行说明.md#控制台网页)）：

1. 两端口空闲时启动旧包，打开「上传平台」页面并保留该浏览器标签页，记录候选号、配套上传包、进程目录、工作目录与已加载入口脚本名。
2. 平滑退出旧包及其启动的上传后台并确认端口释放，在同一工作区启动候选包并复核上述信息；回到原标签页核对当前脚本后刷新页面，确认加载的新脚本与候选包 `录播/app/web/dist/index.html` 一致。
3. 上传面板就绪后切至「设置」，切到 MuMu「切片」再切回，同时在测试浏览器暂缓本次 `GET /api/uploads/panel?page=overview` 响应：页面应保持显示「设置」且无「正在连接上传平台」提示；点击「作品」看到作品页后再放行响应，确认停留「作品」且保留同一内嵌页（对应自动化用例见 `web/tests/upload_panel.test.ts`）。

### 录制收尾与投稿故障复验

复用失败版本的记录，按相同触发条件验证候选版。以尾片暂存文件被占用为例，占用期间确认没有重复建单，解除占用后分别检查直接补办和重启同库补办，核对清单包含尾片、文件顺序正确，按原请求键查回唯一受理任务。对应[收尾等待归档用例](test_session_deliveries.py)。

报告中注明受测包与环境，分开记录模拟接收、隔离上传平台实际受理和 B 站站内结果。仅凭未开启自动投稿的实录没有交单，无法验证拦截逻辑。

### 录制交接、后台复验与实例让位

1. 按[后端测试](#后端测试)选择交接、媒体队列和实例优先级用例。涉及页面时在桌面和窄屏核对命令与媒体进度分开显示、旧页面无法覆盖新决定、房间收尾最后一次刷新可见。
2. 用两套独立进程、数据库和同一测试锁目录验证日常优先，再按[隔离测试与日常共用实例](../docs/运行说明.md#隔离测试与日常共用实例)做实机短测。慢片用隔离素材或仅本次进程的延迟注入。记录需求、接收、退出、锁释放、日常首帧及文件最终归档。
3. 同包长测跨多次实际 30 分钟切片和榜单轮询。投稿验证只用虚构账号与合成媒体，核对隔离平台实际受理和原键查回，不启动投稿执行进程。

### 原任务恢复短测与长测脚本复验

- **恢复短测准备。** 仅中断已核实归当前任务持有的采集进程并用其 Windows 句柄确认退出。若采集已自行中断，核对同一采集编号的停止事件后继续等待原任务重试。核对同一任务、实例、逐次放行回执、10 秒稳定观察与常规片双轨完整解码。受调度的原任务没有按次数冷却的等待阶段。
- **同场接录。** 组装长测脚本时，可用 [`_longrun_recovery.py`](../scripts/_longrun_recovery.py) 跟踪本场重试、后继任务和到点停止。主控已安排重试时继续等待，原任务与后继任务各自保留退出结果。到点按场次撤销录制意图，退避期同样可停。
- **继续出片。** 核对同一主播、房间和场次。待核对片之后要有场内片号更大的常规片。若由后继任务接录，常规片的采集起点不得早于原任务退出。按[交接与校验流程](../docs/设计说明.md#采集封装fmp4-整理与代际)核对该片开片、交接、身份、后台校验及实际归档文件，常规片通过双轨完整解码才算恢复。
- **脚本适用范围**。[短测回放](../scripts/check_recovery_capture.py)与长测模块的 `verified_normal` 按 `segment_handed_off`、后台结论和正式文件身份核对。仅交接时继续等待，矛盾证据判失败。恢复常规片需另过双轨完整解码。音频故障注入单列，纯视频片不能代替恢复双轨的证据。
- **异常分级回归**。用 [test_session_grading.py](test_session_grading.py) 复核跨片身份、迟到冲突、末尾覆盖与一次性合投，用 [test_recording_audio.py](test_recording_audio.py) 检查真实坏 AAC、纯视频、局部缺音、启动恢复和转封装复用。整场排队见 [test_session_deliveries.py](test_session_deliveries.py)，锁归属与让位见 [test_instance_priority.py](test_instance_priority.py)。
