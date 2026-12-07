# 测试入口

| 检查 | 运行目录 | 命令和条件 |
| --- | --- | --- |
| 文档链接 | 仓库根目录 | `python scripts/check_docs.py`，只需 Python 标准库和 Git。[覆盖范围](../docs/README.md#文档维护与检查) |
| Python 测试 | 仓库根目录 | 选择已安装 `requirements-test.txt` 的 Python 3.11，再按下节运行 pytest。可用 `python -c "import sys; print(sys.executable)"` 确认当前解释器。 |
| 前端测试 | `web/` | 首次或依赖变化后 `npm ci`，再用 `npm test`；项目已用 Node 24 和 npm 11 验证。 |
| 前端类型检查 | `web/` | 同一套前端依赖，`npm run typecheck` 单独检查类型，`npm run build` 在类型通过后生成生产包。 |
| 制包 ZIP 小样本 | 仓库根目录 | 按下节创建新的测试临时目录，把 pytest 目标换为 `tests/test_portable_build.py`。小 ZIP 现场生成。 |

三个工作流用于拉取请求或推送到 `main`。文档检查覆盖所有改动。前端检查覆盖 `web/` 和它自身的配置。制包检查覆盖 PowerShell 制包入口、Python 构建脚本、小样本测试和它自身的配置。[文档工作流](../.github/workflows/docs-check.yml) · [前端工作流](../.github/workflows/web-check.yml) · [制包工作流](../.github/workflows/portable-zip-check.yml)

## 后端测试

在仓库根目录、Python 3.11 环境中安装 `requirements-test.txt`。Windows 子进程与信号测试只在 Windows 运行；真实媒体夹具使用与产品相同的固定 Gyan FFmpeg/ffprobe，按[运行说明](../docs/最小调度运行说明.md#固定媒体工具部署)部署。缺少这套工具会明确失败，不通过 PATH 替代或跳过来宣称媒体验收通过。

每次使用新的仓外临时目录，避免 pytest 的 `--basetemp` 清理既有产物：

```powershell
python -m pip install -r requirements-test.txt
$Dev = Join-Path (Split-Path (Get-Location).Path -Parent) 'mumu_lbcut_tool_dev'
$Batch = 'console-tests-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
$TestRoot = Join-Path $Dev ('mumu_lbcut_tool_tmp/' + $Batch)
New-Item -ItemType Directory -Path $TestRoot | Out-Null
python -m pytest tests -q -p no:cacheprovider --basetemp "$TestRoot/work" --junitxml "$TestRoot/results.xml"
```

定向回归时，将上面命令中的 `tests` 换为对应文件路径，例如 `tests/test_recording_resume_tail.py`。故障场景可从下表直接进入。

| 文件 | 验证边界 |
| --- | --- |
| `test_portable_build.py` | 核对最终整合 ZIP 与本次输入、指定上一版的上传目录。缺文件、多文件、同名等长改一个字节或无法读取上一版时，候选留在构建目录。[制包入口和摘要读法](../scripts/README.md#制作-windows-录播便携包) |
| `test_segment_uploads.py` | 本机 HTTP 保护、独立 SQLite、真实 YAML 和录像引用、预览零建单、版本变化、账号 MID、原部署、丢回包查回和原库拒写。上传平台由测试模拟。 |
| `test_session_deliveries.py`、`web/tests/session_posting.test.ts` | 开录标题冻结、收尾补查、房间复用、跨 Job 有序分 P、媒体校验、关闭开关、只读查回、重启和手动入口竞争。上传平台由测试模拟，前端使用组件测试环境。 |
| `test_script_worker_process.py` | 真 Windows 子进程、合成媒体和实际 Ctrl+Break；脚本正常停止/最终片判定及忽略信号后的有界强制回收，不操作设备 |
| `test_script_safety.py` | 脚本导入/帮助/预览无设备副作用，独立输出、离线解析、严格实例映射、有界客户端、取消及验收反例；设备/网络为替身，专属睡眠进程测试超时不涉及 MuMu；不能替代实机验收 |
| `test_ui_dump_runtime.py`、`test_room_locator.py`、`test_navigation_budget.py` | 32 位 UI 导出命令、路径注入拒绝、精确 serial 和指标归类；非零/缺入口/超时不误读或点击，唯一文件及预算约束；设备为替身 |
| `test_worker_state_machine.py`、`test_worker_watchdog.py`、`test_worker_lifecycle_state.py` | ADR 0008 状态迁移、入队容量和优先级、旧监控迟到，以及真实 Controller 的早退、恢复和停止收尾。设备和采集进程使用替身。[K18 验收记录](../docs/证据/验证/20261205-K18录制告警队列.md) |
| `test_console_controls.py`、`test_scheduler_integration.py` | 真实 SQLite、本场意图、失败恢复、按主播停止、命令原子提交与幂等、跨来源迟到观测；设备与解析结果为注入边界 |
| `test_console_api.py` | FastAPI 请求/响应、严格参数、分页与筛选、历史关联、北京时间统计、告警、日志尾部和静态托管；测试日志与静态夹具均在临时目录 |
| `test_console_query_process.py` | 真实受控子进程；分阶段阻塞、IPC 截断、重复超时、容量与解析器进程复用、回收失败。网络阻塞为合成注入，不调用外网 |
| `test_console_lifecycle.py` | 独立 Windows 宿主；端口占用、双主控、初始化/调度异常、Ctrl+C/Ctrl+Break、强杀时仅回收查询 Job；浏览器替身发起真实 HTTP 请求，覆盖慢初始化、健康旧服务冲突、缺前端、打开失败及阻塞时仍可退出。模拟录制子进程不等于真实 MuMu |
| `test_console_browser.py` | CLI 默认值及传参、IPv4/IPv6 访问地址、HTTP 启动顺序、关闭/失败守卫、单次派发、线程和系统打开失败；浏览器调用为替身，不弹出真实浏览器 |
| `test_real_process_delivery.py` | 真实 Worker 控制句柄、HTTP/CLI、合成媒体和事件收尾。覆盖 Popen 后未写 PID 的主控退出、旧实例占用、两段回放及 SQLite 等锁、超时和提交故障后的服务恢复。模拟器与导航为隔离边界。 |
| `test_room_scanner.py`、`test_minimal_loop_regression.py` | 逐目标收取、容量不足不分配序号、UNKNOWN 保留可信状态及任务去重 |
| `test_pinned_media_tools.py` | 固定路径、旧版与不同构建拒绝、配套配置不一致拒绝、依赖失败前不启动设备；进程执行为替身 |
| `test_aac_without_keyflag.py` | 独立源 MKV、真实命名管道和分析器重启，逐流比较全部编码包、检查 DTS 和完整解码。负对照包括移除 AAC 兼容参数、传输时丢失或重复媒体块。 |
| `test_continuous_real_transport.py`、`test_stream_monitor_media.py` | 固定版本真实媒体传输、总时长封口与分析分支重建；循环输入可能有 AAC padding，CSV 相邻端点不替代逐包无漏失校验 |
| [运行期身份](test_runtime_identity.py) | 短暂失证后两次重新匹配，断言仍只有一条采集管线，风险只标到相应切片。持续失证、稳定错房、过期及迟到观察另测。[受控切房实机范围](../docs/证据/验证/20261117-K17运行期周期身份核验实施验证.md#6-限制与收尾要求) |
| [断线续录与冻结尾片](test_recording_resume_tail.py) · [原任务恢复](test_t26_recovery.py) | 注入设备、进程与时钟，核对冷却后仍是原任务、停止或下播后撤销续录、恢复后的短片及 60 秒尾片边界。台式机另验中断 scrcpy 后续录。[实机注入与隔离验证范围](../docs/证据/验证/20261201-原任务断线续录与尾片判定.md#台式机直播) |
| [续录短测判定](test_recovery_capture_check.py) | 冷却后首次或后续采集成功均可通过。旧回执、旧片、尾片、身份未核实、观察不足十秒、换任务、进程重叠、提前或重复放行都不能算通过。[第 26 版实录回归与台式机短测](../docs/证据/验证/20261207-候选26续录观察与自动重试短测.md) |
| [回房后重启采集](test_recording_resume_tail.py) · [长测同场续录判定](test_longrun_recovery.py) | 第 008 片退房后，回房时首次启动采集失败，原任务重试。另测整个任务退出后的主控退避、同场后继任务的场次片号、过期或混场证据，以及等待重试时到点停止。[008 实录与回归记录](../docs/证据/验证/20261207-008回房后采集崩溃与同场续录回归.md) |
| [中断文件归档](test_recording_archive.py) · [媒体完整性](test_segment_integrity.py) | 核对跨午夜同场编号、中断文件归档与原件保护。覆盖待核对摘要写入失败、文件身份变化、重启续办、复制及目录定位。[015 切房原片与投稿回归](../docs/证据/验证/20261207-待核对原片归档与015切房回归.md) · [桌面定位实测](../docs/证据/验证/20261130-T26原任务续录与中止切片.md#逐项验收) |
| [任务诊断日志](test_task_diagnostics.py) | 核对按分钟汇总、详细开关、任务与回执归属，以及日志输出阻塞时的录制与停止。[日志分级验证](../docs/证据/验证/20261130-录制任务诊断日志分级.md) |
| `test_quality_delivery.py`、`test_worker_events.py` | 质量事件编号／无编号重投、日志回放同编号、正常迟到回标、未知／未完成切片完整性异常、原任务与新任务隔离、事务回滚；调度队列不中断由 `test_scheduler_integration.py` 补充 |
| `test_worker_executor.py`、`test_mumu_client.py`、`test_dep_manager.py` | Windows 独占命令回收树、共享客户端继承管道、无效或失效 HWND、跨进程安装锁、残缺工具与中途退出。 |
| `test_continuous_and_overlay.py`、`test_live_surface_probe.py` | 实际采集命令参数、空页面探针与尾片、清单增量读取和替换。逐轮统计 32 至 1,024 条历史下的访问量和处理时延。 |

### 旧测试承接入口

追溯旧断言时，从相应的行为测试进入。[未知与确认下播](test_scheduler_integration.py) · [看门狗与采集控制](test_worker_controller.py) · [导航实际输入](test_identity_stability.py) · [两个存活进程争用实例锁](test_naming_lock_observability.py) · [切片上传状态列](../web/tests/upload.test.ts)。媒体和查询进程的覆盖范围见上表，历史收敛结果见[任务、切片与性能验证](../docs/证据/验证/20261119-任务切片资源与性能修复验证.md)。

质量标记的 HTTP 非法时间投影、固定时钟跨 24 小时窗口和任务摘要见 `test_console_api.py` 的 `test_quality_*`。原始风险经存储写入，实际列表请求必须成功；单片是内部查询入口，使用同一响应模型验证，不假定存在单片 GET 接口。历史实施和页面联验结果见 [T20 验证记录](../docs/证据/验证/20261117-T20质量标记去重与汇总实施验证.md)。

浏览器启动定向回归运行 `test_console_browser.py`、`test_console_api.py`、`test_console_lifecycle.py`。夹具 `console_host.py` 默认替换浏览器并使用临时静态目录；仅人工桌面验收显式指定 `--open-browser --browser real --static-root <已构建前端目录>`，设备仍为空闲替身。候选部署入口、真实浏览器及远端验证边界见 [T19 验证记录](../docs/证据/验证/20261117-T19控制台启动实施验证.md)。

T16 的隔离浏览器验证使用生产前端、实际 Core API、独立数据与上传 Worker。故障注入和证据位置见 [T16 验证记录](../docs/证据/验证/20261118-T16切片页手动安排上传验证.md)。

## 前端测试

Node.js 环境、依赖安装和开发服务见[运行说明](../docs/最小调度运行说明.md#控制台网页)。在仓库根目录进入前端目录，已安装依赖后执行：

```powershell
cd web
npm test            # Vitest 单元／组件测试
npm run build       # Vue TypeScript 检查与生产构建
```

脚本定义以 `web/package.json` 为准。组件测试使用 jsdom 与接口替身，不打开真实录制机桌面、不证明浏览器布局或手机访问已通过；构建成功也不替代页面联调。按改动核对[当前页面交互](../docs/设计说明.md#控制台页面与交互)和[接口契约](../docs/控制台接口契约.md)。

`quality_flags.test.ts` 核对真实提示组件接收的完整条数、疑似时间与未知条数文案，包括同内容多条、零值、非有限值和名称分组；`job_identity.test.ts` 核对轮询刷新后的风险保留、告警完成和完整性失败原因。

### 上传平台换版验收

选空闲的 Windows 测试机、一个专用工作区和两份网页入口脚本文件名不同的兼容测试包。同一用户的便携包共享启动锁。旧包和候选包先后使用控制台 `http://127.0.0.1:8000` 和上传平台 `http://127.0.0.1:8765`。从源码制作候选网页时使用[仓外独立构建目录](../docs/最小调度运行说明.md#控制台网页)。

1. 两端口空闲时启动旧测试包。保留打开上传平台的浏览器标签页，记录候选号、配套上传包、两个监听进程所在目录、实际工作目录和本页已加载的入口脚本。
2. 平滑退出本轮旧包及它启动的上传后台，确认端口释放。在同一工作区启动候选包并复核上述信息。回到原标签页，记录它实际加载的脚本，再刷新该页，与候选包 `录播/app/web/dist/index.html` 中的入口脚本核对。
3. 上传面板就绪后进入「设置」，切到 MuMu 的「切片」再切回。只在测试浏览器中暂缓这次 `GET /api/uploads/panel?page=overview` 的响应。页面仍应显示「设置」，没有「正在连接上传平台」提示。实际点开「作品」，看到作品页后再放行响应。检查仍在「作品」且同一内嵌页面保留。记录请求等待、点击生效、响应放行的顺序。[组件时序用例](../web/tests/upload_panel.test.ts)

记录注明实测的标签页。用户现场不可访问时，单列隔离演练结果和原现场待核对项。

## 实机验收与记录

自动化不启动真实 MuMu、不读取旧运行库。实机需另行确认允许的目标、实例与共享锁，使用独立数据和录像目录；验证命令结果后仍须核对任务、切片终态和 ffprobe。[历史后端验收表](../archive/docs/方案/20261111-调度控制台后端接口实施方案.md#9-验收标准)可作为覆盖参考，当前预期行为以需求、设计和接口契约为准，未验项目以[待办](../docs/待办.md)为准。

实机测试选取目标时，可先核对[历史候选名单](fixtures/sample_rooms.json)及当次授权范围；名单只提供入口，不代表目前在播或获准使用。重新确认目标状态及实例占用后再执行。接力长测由调度器按任务换播，外部巡检按风险和异常调整；计时、连续采集及音画同步可参考[六小时长测方法](../docs/证据/验证/20261112-六小时长稳测试验证.md#检查方法与验收边界)，其中的代码版本、脚本试跑和当次结果只代表历史批次，不自动作为新测试的通过证据。

审查及测试时按改动选择相关边界，例如启动中停止、依赖调用异常、失败重试、迟到结果和部分成功；在对应测试中核对实际状态与结果，不以正常路径通过代替异常分支验证。

### 录制收尾与投稿故障复验

先记失败版本、触发条件和用户实际得到的结果。用同一条件验证候选版，跟到录像归档和上传端受理，按故障涉及的恢复路径记录文件顺序、任务数和再次查询的任务号。已有旧版原始证据时直接引用，标明当次使用的是受控替身、实际包还是实机。

例如，尾片暂存文件被占用时，先看占用期间有几单，再分别验证解除占用后直接继续和重开同一数据库。最终核对包含尾片的清单及唯一受理任务。源码回归可单跑 `test_session_deliveries.py::test_closing_waits_for_last_archive_before_automatic_submission`。历史失败版本与真实 Windows 文件占用的通过记录见[第 6、7 版对照](../docs/证据/验证/20261124-录播工作目录与场次录像验收.md#2026-11-24-整场自动投稿定向补验)。
