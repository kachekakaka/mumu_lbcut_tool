# mumu_lbcut_tool

本项目用于在 MuMu 上长期无人值守录播。命令行和网页控制台通过 HTTP 查询和控制任务。调度器用 SQLite 保存任务，负责开下播查询、去重排队、实例分配和后台验片。单路录制进程（Worker）负责进房核验、持续采集、[故障恢复](docs/设计说明.md#原任务续录冷却与退出退避规则)和切片交接。

在录制机控制台可以给主播单独开启[原始流录制](docs/运行说明.md#在主播页录制原始流)，与模拟器同录或单独使用。可分别启用 [B 站整场投稿](docs/运行说明.md#在主播页启用自动投稿)和[百度网盘自动上传](docs/运行说明.md#在主播页设置百度网盘)，也可以从切片页[手动安排单片](docs/运行说明.md#在切片页手动安排上传)。

运行环境：Windows、Python 3.11、MuMu、scrcpy（含 PR #7180 补丁），以及固定的 Gyan FFmpeg/ffprobe 9.0.2 full build。工具部署见 [运行说明](docs/运行说明.md#源码环境与部署)。Python 运行依赖见 `requirements.txt`，测试依赖见 `requirements-test.txt` 和 [测试入口](tests/README.md)。

Windows x64 整合包解压后双击「启动MuMu.cmd」，首次选择工作目录。Python、网页和采集工具随包提供。也可以使用独立录播包。[便携包运行说明](docs/运行说明.md#windows-便携包) · [制作候选 ZIP](scripts/README.md#制作-windows-录播便携包)

## 文档入口

| 要了解的内容 | 入口 |
| --- | --- |
| 启动控制台、查找录像、排查断线 | [运行说明](docs/运行说明.md) |
| 确认产品行为、核对业务术语 | [需求说明](docs/需求说明.md) · [术语表](CONTEXT.md) |
| 查实现流程、页面行为或 HTTP 字段 | [设计说明](docs/设计说明.md) · [接口契约](docs/控制台接口契约.md) |
| 选择测试、查尚未验证的事项 | [测试说明](tests/README.md) · [待办](docs/待办.md) |
| 使用维护脚本、核对设备操作范围 | [脚本说明](scripts/README.md) |
| 查协作约定、设计决定和归档依据 | [协作约定](AGENTS.md) · [文档索引](docs/README.md) |

## 项目目录与文件存放

下图以仓库所在的父目录为起点。仓库内的相对路径按仓库根目录解析。

便携包默认使用解压目录的同级 `mumu_lbcut_tool_dev` 作为工作目录。可另选工作目录和专用录像根。[目录设计决定](docs/adr/0023-recording-workspace-and-session-directories.md)

```text
项目父目录/
├─ mumu_lbcut_tool/                  Git 仓库
│  ├─ AGENTS.md                     长期协作规则
│  ├─ README.md                     项目入口与文件存放约定
│  ├─ .gitignore                    本地文件忽略规则
│  ├─ docs/
│  │  └─ README.md                  文档结构与生命周期
│  ├─ web/                         网页控制台源码；web/dist/ 构建结果与 node_modules 不进 Git
│  ├─ tests/                       测试代码、固定夹具与测试说明
│  └─ archive/docs/                归档方案与失效决定
└─ mumu_lbcut_tool_dev/             仓外工作目录
   ├─ mumu_lbcut_tool_tmp/          临时文件与测试产物
   └─ mumu_lbcut_tool_dists/        打包产物
```

| 位置 | 存放内容与边界 |
| --- | --- |
| 本仓库 | `src/mvp/`、`src/worker/`、`src/orchestrator/`、`src/companion/`、`src/origin_stream/`、`web/`（网页控制台源码及其单元测试）、源码依赖、长期文档与可重复测试。不保存运行数据库、真实录像或网页构建结果 |
| `scripts/`、`archive/scripts/` | 前者保存维护入口；后者保存已退役脚本的源码文本和用途说明，不作为可运行工具；既有现场产物的整理须另行确定 |
| `../mumu_lbcut_tool_dev/mumu_lbcut_tool_tmp/` | 临时脚本、草稿、探针、构建中间文件、测试输入副本、输出、日志、截图、报告及验包解压副本 |
| `../mumu_lbcut_tool_dev/mumu_lbcut_tool_dists/` | 打包生成的程序目录、安装包、便携包及发布压缩包；测试包同样放在这里，并在名称中注明测试用途 |
| 包根 `workspace.json` | 指向选定的工作目录，仅保存绝对路径 `dataDirectory`。仅同版调度库可以复用指针，见[换包说明](docs/运行说明.md#windows-便携包)。开发机和制包产物不带指针 |
| 工作目录 `runtime-console-unified/` | 录播端的调度数据库、录播设置、投稿部署绑定、交付关联与任务日志。源码版用 `run --data-dir` 可指定其他独立目录 |
| 工作目录 `upload-platform/` | 整合包上传端的数据库、引擎私有状态和上传日志，由上传端管理 |
| 工作目录 `recordings/` 或指定的录像根 | `_录制中/` 保存采集台账和过程媒体，已归档录像在 `<主播>/<场次>/`。中断文件的去向见[场次目录决定](docs/adr/0023-recording-workspace-and-session-directories.md) |
| 正式录像的场次目录 | 安排投稿时生成整场 `upload.yaml` 或手动单片 `投稿/<片号>/upload.yaml`，两者引用本场原视频 |
| 场次内的 `原始流/` | 独立编号的无损 MP4 分卷。源段暂存在录像根的 `_录制中/origin/<暂存编号>/`，由程序核验、发布并按登记清理 |
| 场次内的 `网盘交付/<作品号>/` | 百度独立的 `upload.yaml` 和本次交付所需的伴随快照。视频直接引用正式成片。请勿手工清理仍在排队或待核对的快照 |
| `%LOCALAPPDATA%\MuMuLBCut` | 同一 Windows 用户共享的便携启动锁、实例锁和原始流收尾锁 |
| `../mumu_lbcut_tool_dev/runtime-console/` | 旧版调度与安排数据，保留原目录 |
| `../mumu_lbcut_tool_dev/runtime/` | 保留旧运行数据及共享实例锁；新服务不读取旧库、不迁移或覆盖已有数据库 |
| `../mumu_lbcut_tool_dev/tools/` | scrcpy 与固定媒体工具；ffmpeg/ffprobe 成套放入 `ffmpeg-9.0.2-full_build/bin/`，二进制不进 Git，具体部署见运行说明 |

临时与测试材料按任务或批次分子目录，例如 `mumu_lbcut_tool_tmp/20261020-任务名称/`；同日多批次追加序号。打包产物使用独立目录或文件名，不覆盖已有版本。打包目录存放产物，验包运行和解压副本放入临时目录；打包产物不混入私人配置或测试运行数据。

需要长期维护、可重复执行的测试代码及固定夹具放在仓库 `tests/` 中；一次性测试脚本、现场样本、测试输出和大体积材料放在外部临时目录。需长期保留的验证摘要进入文档，具体规则见 [文档说明](docs/README.md)。

目录用途不代表可以自动清理；数据保护与操作授权遵循 [AGENTS.md](AGENTS.md)。

## Git 忽略范围

[.gitignore](.gitignore) 覆盖系统杂项、编辑器临时文件、常见本地环境文件，以及误放在仓库根目录的私人数据、临时文件、日志、测试输出和打包目录。这些忽略项不代表允许改用仓内目录存放产物，仍应使用上表约定的位置。

两个外部工作子目录本就在仓库之外，不需要用越过仓库根目录的忽略规则处理。忽略规则只是防误加入措施，不是凭证识别器，不替代提交前的内容检查，也不会自动取消已跟踪文件。

按实际工具维护依赖和缓存规则。不要笼统忽略所有图片、压缩包、数据库扩展名，或任意层级的 `data`、`media` 等目录，以免遮蔽源码、文档素材和经审查的测试夹具。环境示例文件仅在确认不含真实凭证后纳入版本管理。新增规则时同时核对应该忽略的产物与应该保留的源码。
