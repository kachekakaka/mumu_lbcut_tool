# 维护脚本

本目录维护设备诊断、文档检查、媒体与事件分析、Windows 便携包构建入口。退役脚本见[归档说明](../archive/scripts/README.md)。涉及联网或设备操作的录制脚本省略 `--execute` 时只做本地预览。选房先按[实机选房说明](../tests/README.md#实机选房参考名单)筛选本次获准查询的入口。换版演练、恢复短测和长测见[实机验收](../tests/README.md#实机验收与专项复验)。

## 制作 Windows 录播便携包

在 Windows x64 构建机安装 PowerShell 7、Git、带 pip 的 64 位 Python 3.11 与 Node.js/npm，按[运行说明](../docs/运行说明.md#源码环境与部署)备齐含 PR #7180 修复的 scrcpy 5.0.1 补丁版及固定 Gyan FFmpeg/ffprobe 9.0.2，在仓库根目录执行（每次使用新的候选号）：

```powershell
pwsh -NoProfile -File scripts/build_windows_portable.ps1 -Candidate 1
```

可选参数：`-EmbedZip` 指定 Python 3.11.9 x64 嵌入式 ZIP、`-Wheelhouse` 指定匹配[依赖锁](portable/requirements-win311.lock)的本地 wheels、`-ToolsDirectory` 指定工具目录。未显式传入 `-EmbedZip` 或 `-Wheelhouse` 时，构建脚本会自动探测并复用仓外 `mumu_lbcut_tool_dev/build_cache/` 下的 `python-3.11.9-embed-amd64.zip` 与完整 `wheelhouse/`（离线命中零联网，缺失时下载并自动缓存），前端 `npm ci` 附带 `--prefer-offline` 优先复用本地缓存。前端在独立临时目录按锁文件构建，成品输出至仓外 `mumu_lbcut_tool_dists`，包内 `release.json` 记录源码版本、工作区改动与依赖清单。便携包日常使用见[运行说明](../docs/运行说明.md#windows-便携包)。

制作含上传平台的整合候选（文件名以 `-combined.zip` 结尾，入口「启动MuMu.cmd」）需传入支持 `upload_platform.portable_control` 的上传便携包；若要求沿用上一版上传端，既可同时传入 `-UploadZip` 与 `-PreviousCombinedZip`，也可仅传入 `-PreviousCombinedZip` 直接从上一版整合成品包复刻「上传」目录：

```powershell
pwsh -NoProfile -File scripts/build_windows_portable.ps1 -Candidate $Candidate -PreviousCombinedZip $PreviousCombinedZip
# 升级或显式对照独立上传包时同时传入：
pwsh -NoProfile -File scripts/build_windows_portable.ps1 -Candidate $Candidate -UploadZip $UploadZip -PreviousCombinedZip $PreviousCombinedZip
```

构建脚本会逐文件、逐字节核对最终 ZIP 的「上传」目录与本次输入包及上一版成品的一致性：仅核对全部通过才会移入成品目录并打印「已验证沿用上一版」，失败时候选保留在构建目录。

锁定的二进制依赖包括 CPython 3.11 Windows x64 的 PyAV。整合包解压后在「录播」目录执行 `.\python\python.exe -B -X utf8 launcher.py check --combined`。自检会验证固定的 FFmpeg 与 ffprobe，在独立低优先级子进程取得共享锁后，用合成双轨 FLV 在内存封装 MP4 并逐包回读，检查 PyAV 的版本、来源、解释器隔离和主控未加载情况。普通启动不重复执行合成样本测试。远端台式机实机测试采用「GitHub 拉取基线 ＋ 轻量增量包 → 台式机原地出包」的低流量流程，详见[台式机隔离测试](../tests/README.md#台式机隔离测试)。

## 入口与参数

| 入口 | 必需参数 | 用途和执行副作用 |
| --- | --- | --- |
| `build_windows_portable.ps1` | `-Candidate` | Windows 便携包与整合包构建总入口，内部调用 `portable/build.py` 组装 Python、前端、工具与启动脚本 |
| `portable/build.py` | 由构建脚本调用 | 实际执行便携包/整合包目录组装、依赖清单生成（`release.json`）及上传目录逐字节核对 |
| `portable/launcher.py` | 由包根 `.cmd` 调用 | 便携包与整合包统一启动器，负责工作目录选择、`workspace.json` 维护、硬链接校验、共享启动锁与上传后台启停 |
| `check_docs.py` | 无 | 只读检查工作区全部 Markdown 的仓内相对链接与标题锚点；覆盖规则见[文档维护与检查](../docs/README.md#文档维护与检查) |
| `launch_vm.py` | `--vmindex` | 启动指定 MuMu 实例并连接确认的 ADB 地址；不自动关闭实例 |
| `dump_screen.py` | `--vmindex --output-dir` | 对已开机实例通过 32 位 UIAutomator 导出 UI XML 与焦点；拉取成功后清理设备临时文件 |
| `save_screenshot.py` | `--vmindex --output-dir` | 对已开机实例截屏并校验 PNG 完整性后落盘；不自动开机 |
| `parse_ui.py` | `--input` | 离线解析 UI XML；支持 `--filter all\|top\|controls` 与 `--top-y 300`，无设备操作 |
| `inspect_recording.py` | `--input` | 只读检查单个 MP4 的音视频轨与时长信息；时长差不等于音画同步测量 |
| `inspect_events.py` | `--input` | 只读统计 NDJSON 事件与生命周期序列并报告坏行；支持 UTF-8/UTF-16 BOM |
| `scan_samples.py` | `--input` | 执行时逐项查询输入名单，脚本本身不筛除目标。[输入格式](#选房名单输入)及并发设置见下文 |
| `check_recovery_capture.py` | `--database --job-id --after-generation --media-bin` | 只读回放原任务恢复短测，按[续录验收](../tests/README.md#原任务恢复短测与长测脚本复验)核对停写交接、后台归档、文件身份及双轨完整解码 |
| `_longrun_recovery.py` | 供验收包导入 | 跟踪同场重试、后继任务和到点停止。常规片检查的适用范围见[续录验收](../tests/README.md#原任务恢复短测与长测脚本复验) |
| `verify_worker_e2e_live.py` | `--vmindex --target --output-dir` | 对指定目标执行受控短录制与主动停录验证，无自动选房或旧房间兜底 |

所有脚本支持从任意目录以绝对路径调用（用户相对路径按调用目录解析）。以下示例省略 `--execute`，默认仅本地预览：

```powershell
py -3.11 scripts/launch_vm.py --vmindex $Instance
py -3.11 scripts/save_screenshot.py --vmindex $Instance --output-dir $EvidenceRoot
py -3.11 scripts/verify_worker_e2e_live.py --vmindex $Instance --target $WebRid --output-dir $EvidenceRoot
```

## 依赖、输出与安全边界

- **依赖与工具**：要求 Python 3.11 与根目录 `requirements.txt`（无 OpenCV 依赖，截图校验使用 Pillow）。媒体检查强制使用[固定 Gyan FFmpeg/ffprobe](../docs/运行说明.md#固定媒体工具部署)，Worker 验证强制开启 `--require-local-tools`，不下载或回退系统 PATH。UI 导出共用 32 位入口策略，详细规则见[设计说明](../docs/设计说明.md#32-位-uiautomator-入口策略)；命令非零退出时即使写出 XML 亦只留存为失败材料并返回错误。
- **输出位置**：UI、截图与 Worker 验证输出必须位于仓库之外，每次创建独立批次目录，不覆盖旧报告或删除旧录像，失败材料保留。
- **实例锁与超时**：设备脚本与 Worker 共用实例锁目录，同锁目录内拒绝并发占用且不绕锁取证；管理映射不足或冲突时拒绝执行，不按端口公式猜测设备。外部命令均带硬超时，回收仅限本次独占客户端，不强杀共享 ADB server；冷启动取消不撤销已提交给 MuMu 的开机请求。
- **Worker 验证边界**（`verify_worker_e2e_live.py`）：
  - 默认 `--target-kind web_rid` 独立查询确认在播及房间/UID 后启动，亦支持 `--target-kind room_id --expected-anchor-uid`（可附 `--web-rid`）。默认开启严格身份核验；显式 `--allow-unconfirmed-identity` 仍阻断可靠冲突且不计作正常身份验收。
  - 默认片长 20 秒、观察 50 秒（`--segment-duration >= 5`、`2 * segment_duration + 10 <= record_seconds <= 600`、`--navigation-timeout` 默认 300 秒/范围 60～900 秒）。仅当存在配对事件、非最终片与停止后唯一最终片、双轨有效且无异常/恢复/质量告警时才判通过。
  - 执行期间会启动指定实例、调整静音/帧率/稳定渲染、置底窗口，进入应用操作后收尾关闭抖音，不自动还原设置或关机。超时先平滑停止再仅回收确认归属的 Worker 与采集/分析子进程（强制回收算失败）。

## 扫描输入与退出码

### 选房名单输入

`scan_samples.py` 读取非空 JSON 数组，每项至少包含整数 `id` 和字符串 `entry`。入口接受 `web_rid` 或完整直播网页链接，拒绝短链、重复 `id` 或规范化重复入口。传入 `--execute` 且整份输入通过格式检查后才联网查询，不操作设备。`--workers` 默认 2、上限 10。单项失败不影响其余项，`UNKNOWN` 表示状态未知。

### 脚本退出码

| 退出码 | 含义 |
| --- | --- |
| `0` | 检查成功或预览未执行；`verify_worker_e2e_live.py` 仅正常通过返回 `0` |
| `2` | 命令行参数缺失或组合非法 |
| `3` | 输入、依赖、实例占用、设备或外部命令执行错误（详情见 stderr，失败材料保留） |
| `4` | 媒体缺轨/分析不完整、坏事件行、扫描存在 `UNKNOWN`，或 Worker 验收含告警/未满足条件 |
| `130` | 被 `KeyboardInterrupt` 中断 |
