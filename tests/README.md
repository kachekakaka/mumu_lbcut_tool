# 测试入口

| 检查 | 运行目录 | 命令和条件 |
| --- | --- | --- |
| 文档链接 | 仓库根目录 | `py -3.11 scripts/check_docs.py`，只需 Python 3.11 标准库和 Git。[覆盖范围](../docs/README.md#文档维护与检查) |
| Python 测试 | 仓库根目录 | 使用已安装 `requirements-test.txt` 的 Python 3.11，按下节命令配合仓外 `--basetemp` 运行 pytest |
| 前端测试 | `web/` | 首次或依赖变化后 `npm ci`，再用 `npm test`（已用 Node 24 / npm 11 验证） |
| 前端类型检查与构建 | `web/` | `npm run typecheck` 单独核对类型，`npm run build` 在类型通过后生成生产包 |
| 制包 ZIP 小样本 | 仓库根目录 | 使用新仓外临时目录单独运行 `tests/test_portable_build.py` |

三个 GitHub 工作流用于拉取请求或推送到 `main`：[文档工作流](../.github/workflows/docs-check.yml) · [前端工作流](../.github/workflows/web-check.yml) · [制包工作流](../.github/workflows/portable-zip-check.yml)。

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

定向回归时将 `tests` 替换为具体文件（例如 `tests/test_recording_resume_tail.py`）。全部 58 个后端测试文件按领域索引如下：

| 领域 | 测试文件 | 验证边界 |
| --- | --- | --- |
| 文档与制包 | `test_doc_links.py`、`test_portable_build.py`、`test_portable_settings.py` | 仓内 Markdown 链接与锚点；整合 ZIP 逐文件核对、伴随依赖锁定与白名单；便携包工作目录指针、录像盘与硬链接校验 |
| 调度与控制台核心 | `test_console_api.py`、`test_console_controls.py`、`test_scheduler_integration.py`、`test_quality_delivery.py` | FastAPI 参数与响应契约、分页筛选、北京时间统计、告警、桌面定位、日志尾部、静态托管；真实 SQLite 本场意图、失败退避、命令原子性与幂等、跨来源迟到观测、强制 `event_id` 去重与迟到质量回标 |
| 控制台进程与查询隔离 | `test_console_browser.py`、`test_console_lifecycle.py`、`test_console_query_process.py`、`test_real_process_delivery.py` | 浏览器就绪打开与关闭守卫；Windows 宿主端口/锁冲突、信号回收与 11 槽查询进程 Job Object 隔离；分阶段阻塞、IPC 截断与超时回收；真实 Worker 句柄、事件回放与 SQLite 故障恢复 |
| 切片归档与上传交接 | `test_recording_archive.py`、`test_archive_retry.py`、`test_segment_uploads.py`、`test_session_deliveries.py`、`test_room_merge_window.py` | 跨午夜与 `<YYYY-MM-DD_HHMM>_<room_id>` 场次目录归口、同房号顺延片号、自然下播合场静默等待期与超期复播转待核对、中断片与待核对原片保存、原盘缺失重试归档；与录制台账共用 SQLite 的本机上传保护、真实 YAML 与录像引用、部署绑定与幂等查回；开录标题冻结、跨任务分 P 顺序、关闭开关与手动入口竞争 |
| 场次伴随采集 | `test_companion_capture.py`、`test_companion_rooms_api.py` | 协议签名（QuickJS 沙箱）与 `OwnRoom.room_ids` 解码、7 类互动消息与点赞过滤、无哈希榜单精确结构变更判定与下播空榜保护、单账号串行门禁与 429/401 恢复、跨重试续采、无视频场次归口、主控重启缺口续写与本机 `local_only` 凭据安全边界；单场房间数据归口列表、无哈希增量缓存、残缺尾行容错、连击折叠估算、分钟趋势桶、切片偏移映射、榜单历史升降 diff 及本机打开目录守卫 |
| Worker 生命周期与恢复 | `test_worker_cli.py`、`test_worker_controller.py`、`test_worker_state_machine.py`、`test_worker_lifecycle_state.py`、`test_worker_events.py`、`test_worker_cleanup.py`、`test_worker_startup_gate.py`、`test_recording_resume_tail.py`、`test_t26_recovery.py`、`test_task_diagnostics.py` | CLI 参数与合法身份校验；状态机单向迁移、有界告警队列与退出顺序；stdout 断管切日志补账；收尾强制关闭抖音边界；开录三轮窗口门禁；同任务断线续录、滚动冷却、60 秒下播尾片与回房首帧失败重试；诊断日志按分钟汇总与实时开关 |
| 导航、身份与画面监测 | `test_room_locator.py`、`test_worker_navigator.py`、`test_navigation_budget.py`、`test_identity_stability.py`、`test_runtime_identity.py`、`test_preflight_gate_popup.py`、`test_live_surface_probe.py`、`test_worker_watchdog.py`、`test_stream_monitor.py`、`test_continuous_and_overlay.py` | 目标定位与资料页回退、共享总预算、双标识稳定复核与冲突宽限；运行期 10 秒周期只读身份核验与风险区间回标；弹窗白名单安全消解；窗口焦点/首页 1.5 秒复查与面板遮挡关闭；看门狗分级动作与录像流冻结/静止/低帧率判定 |
| 真实媒体与传输 | `test_pinned_media_tools.py`、`test_segment_integrity.py`、`test_aac_without_keyflag.py`、`test_continuous_real_transport.py`、`test_stream_monitor_media.py` | 固定 FFmpeg/ffprobe 校验；fMP4 无重编码整理与双轨首尾解码；无关键帧标记 AAC-LC 逐包与 DTS 校验；真实 Windows 命名管道传输、总时长封口与分析进程重建 |
| 设备工具与辅助脚本 | `test_config.py`、`test_dep_manager.py`、`test_mumu_client.py`、`test_adb_target_matcher.py`、`test_ui_dump_runtime.py`、`test_scrcpy_probe.py`、`test_worker_executor.py`、`test_cwd_isolation.py`、`test_instance_lock_multiprocess.py`、`test_room_resolver.py`、`test_worker_resolver.py`、`test_script_safety.py`、`test_script_worker_process.py`、`test_recovery_capture_check.py`、`test_longrun_recovery.py` | 路径发现与隔离、scrcpy 安装锁、MuMu 实例映射与开机重试、32 位 UIAutomator、进程树回收、子进程工作目录隔离、跨进程实例 OS 锁、游客签名状态解析、维护脚本预览安全边界与验收回放脚本判定 |

说明：人工桌面验收浏览器启动时，可通过夹具 `tests/fixtures/console_host.py` 显式传入 `--open-browser --browser real --static-root <已构建前端目录>`（设备仍为空闲替身）。

## 前端测试

Node.js 环境、依赖安装与开发构建方法见[运行说明](../docs/运行说明.md#控制台网页)。在 `web/` 目录下执行：

```powershell
cd web
npm run typecheck   # Vue TypeScript 类型检查
npm test            # Vitest 单元与组件测试
npm run build       # 生产构建（输出至 web/dist/）
```

前端 14 个测试文件覆盖：`client.test.ts`（HTTP 客户端与错误封装）、`commands.test.ts`（命令轮询与去重状态）、`companion.test.ts`（本机/局域网伴随配置隔离、脱敏凭据提交流程与任务详情伴随卡片及房间数据直达链接）、`format.test.ts`（时长/时间/数值格式化）、`instances.test.ts`（实例状态与筛选）、`jobs.test.ts`（任务展示与恢复原因）、`job_identity.test.ts`（运行期身份、风险保留与完整性失败展示）、`labels.test.ts`（状态/原因映射防原型污染与前缀回退）、`quality_flags.test.ts`（质量标记分组汇总与未知时间展示）、`rooms.test.ts`（房间数据纯逻辑格式化、ECharts 双轴与切片/缺口配置、时间定位、观众筛选、在播 5 秒自动刷新暂停、榜单历史切换与非本机隐藏桌面按钮）、`segments.test.ts`（切片筛选、分组与桌面定位交互）、`session_posting.test.ts`（主播整场自动投稿设置、状态与等待合场倒计时展示）、`upload.test.ts`（本机切片上传列与操作状态）、`upload_panel.test.ts`（内嵌上传平台面板切换与延迟响应保护）。

组件测试使用 jsdom 与接口替身，不替代录制机真实桌面操作、跨设备网络连通或真实手机布局验收。

## 实机验收与专项复验

自动化测试不启动真实 MuMu，也不读取旧运行库。实机验证须提前核实允许使用的目标、实例编号与共享锁，使用独立数据和录像目录，命令完成后必须进一步核对任务状态、切片终态与配套 ffprobe/ffmpeg 实际解码结果。未验证事项以[待办](../docs/待办.md)为准。

### 实机选房参考名单

实机测试选取在播目标时，可使用仓内固定的参考名单 [tests/fixtures/sample_rooms.json](fixtures/sample_rooms.json) 并先执行只读扫描刷新当前在播状态（历史房间号不可直接复用，名单仅作候选入口，不代表当前获准录制）：

```powershell
py -3.11 scripts/scan_samples.py --input tests/fixtures/sample_rooms.json --execute
```

### 上传平台换版验收

准备空闲的 Windows 测试机、专用工作目录与两份网页入口脚本文件名不同的兼容测试包（同一用户便携包共享启动锁，旧包与候选包先后使用 `http://127.0.0.1:8000` 与 `http://127.0.0.1:8765`；从源码制作候选页面见[运行说明](../docs/运行说明.md#控制台网页)）：

1. 两端口空闲时启动旧包，打开「上传平台」页面并保留该浏览器标签页，记录候选号、配套上传包、进程目录、工作目录与已加载入口脚本名。
2. 平滑退出旧包及其启动的上传后台并确认端口释放，在同一工作区启动候选包并复核上述信息；回到原标签页核对当前脚本后刷新页面，确认加载的新脚本与候选包 `录播/app/web/dist/index.html` 一致。
3. 上传面板就绪后切至「设置」，切到 MuMu「切片」再切回，同时在测试浏览器暂缓本次 `GET /api/uploads/panel?page=overview` 响应：页面应保持显示「设置」且无「正在连接上传平台」提示；点击「作品」看到作品页后再放行响应，确认停留「作品」且保留同一内嵌页（对应自动化用例见 `web/tests/upload_panel.test.ts`）。

### 录制收尾与投稿故障复验

复验前先记录失败版本、触发条件与实际现象；再用相同条件验证候选版，全程追踪到录像归档与上传端受理，核对文件顺序、任务数量与原键查回的任务号，并明确区分受控替身、实际便携包或实机环境。例如验证尾片暂存文件被占用时，先后核对占用期间不重复建单、解除占用后直接补办及重启同库补办，最终核验包含尾片的投稿清单与唯一受理任务（对应源码回归：`test_session_deliveries.py::test_closing_waits_for_last_archive_before_automatic_submission`）。

### 冷却短测与长测脚本复验

- **冷却短测准备**：仅中断已核实归当前任务持有的采集进程并用其 Windows 句柄确认退出；若采集已自行中断，核对同一采集编号的停止事件后继续等待原任务重试。收到失败或新启动事件时持续等待直至正式成片归档，再以只读回放脚本 `scripts/check_recovery_capture.py` 核对同一任务、实例、放行回执、10 秒稳定观察与常规片双轨完整解码。
- **长测脚本组装与判定**：组装实机长测脚本时，将 [scripts/_longrun_recovery.py](../scripts/_longrun_recovery.py) 随批次入口 `longrun.py` 打包。原任务异常退出且主控安排本场重试时继续等待主控接录；仅当同一主播、房间与场次下，片号晚于待核对片、身份已核实的常规片正式归档并通过双轨完整解码才判继续出片；原任务与后继任务各自保留退出结果，到点按场次撤销录制意图（退避期同样可停）。工具脚本参数与副作用说明见[维护脚本说明](../scripts/README.md)。
