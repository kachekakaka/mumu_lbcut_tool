# 第三方代码来源

## abogus.py

- 来源：[F2](https://github.com/Johnserf-Seed/f2) 0.0.1.7 的 `f2/utils/abogus.py`，PyPI 发行包原样复制，未做修改。
- 版权：Copyright (c) 2023 JohnserfSeed，Apache License 2.0，许可证全文见同目录 [LICENSE](LICENSE)。
- 用途：为直播间状态接口 `/webcast/room/web/enter/` 生成 `a_bogus` 签名参数，调用方见 [room_resolver.py](../room_resolver.py)。
- 依赖：`gmssl`（SM3），版本见仓库 `requirements.txt`。
- 上游说明该项目仅供学习研究；本项目当前仅内部使用，对外分发前需重新核对许可与上游声明。

## webcast.pb

- 来源：[F2](https://github.com/Johnserf-Seed/f2) 0.0.1.7 直播协议定义 `douyin_webcast_pb2.py` 导出的二进制 `FileDescriptorProto`（只读复用自同机 `douyin_live_lab` 已验证产物）。
- 版权：Copyright (c) 2023 JohnserfSeed，Apache License 2.0，许可证全文见同目录 [LICENSE](LICENSE)。
- 用途：为场次伴随采集解析直播间 `/webcast/im/fetch/` 与 WebSocket `PushFrame` / `Response` / `ChatMessage` / `GiftMessage` 等 protobuf 消息，调用方见 [protocol.py](../../companion/protocol.py)。加载时按运行期补丁为 `OwnRoom.room_ids` 启用 `packed` 解码以兼容当前直播流格式。
- 依赖：`protobuf`，版本见仓库 `requirements.txt`。
- 上游说明该项目仅供学习研究；本项目当前仅内部使用，对外分发前需重新核对许可与上游声明。

## webcast_signature.js

- 来源：[F2](https://github.com/Johnserf-Seed/f2) 0.0.1.7 的 `f2/apps/douyin/algorithm/webcast_signature.js`（原样复制，未做修改）。
- 版权：Copyright (c) 2023 JohnserfSeed，Apache License 2.0，许可证全文见同目录 [LICENSE](LICENSE)。
- 用途：在 `quickjs` 独立沙箱（内存上限 32 MiB、单次超时 5 秒、无外部 I/O）内为直播间 WebSocket 建连计算 `signature` 参数，调用方见 [protocol.py](../../companion/protocol.py)。
- 依赖：`quickjs`，版本见仓库 `requirements.txt`。
- 上游说明该项目仅供学习研究；本项目当前仅内部使用，对外分发前需重新核对许可与上游声明。
