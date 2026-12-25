"""增量解析 FLV。每次只向写盘端交出完整的 Tag，切点属于下一段。"""
from dataclasses import dataclass
import time

from . import MIB, VOLUME_TARGET_BYTES
from .timeline import MediaInvalid, _config


class InvalidStream(ValueError):
    pass


class NoEntry(InvalidStream):
    """当前段已完整封口，必须换连接重新取得独立入口。"""


class MissingEntry(InvalidStream):
    """崩溃原件含有不能独立起播的媒体，绝不能作为空文件处理。"""


@dataclass(slots=True)
class Block:
    data: bytes
    media: bool
    cut: str = ""
    missed: int = 0
    discontinuity: bool = False
    forced: bool = False


class Boundary:
    def __init__(self, target=VOLUME_TARGET_BYTES, extra=128 * MIB, seconds=120, clock=time.monotonic):
        self.target, self.extra, self.seconds, self.clock = target, extra, seconds, clock
        self.size = 0
        self.full_at = None
        self.closed = False

    def account(self, block):
        if self.closed:
            raise NoEntry()
        if block.cut:
            self.size = 0
            self.full_at = None
        self.size += len(block.data)
        if self.size >= self.target:
            now = self.clock()
            if self.full_at is None:
                self.full_at = now
            if self.size >= self.target + self.extra or now - self.full_at >= self.seconds:
                self.closed = block.forced = True
        return block


def tag_type(kind, payload):
    if kind == 9:
        if len(payload) < 5 or payload[0] & 15 != 7 or payload[1] not in (0, 1, 2):
            raise InvalidStream("不支持的视频包")
        media = payload[1] == 1 and len(payload) > 5
        return payload[1] == 0, media, media and payload[0] >> 4 == 1
    if kind == 8:
        if len(payload) < 2 or payload[0] >> 4 != 10 or payload[1] not in (0, 1):
            raise InvalidStream("不支持的音频包")
        return payload[1] == 0, payload[1] == 1 and len(payload) > 2, False
    if kind != 18:
        raise InvalidStream("未知 FLV 标签")
    return False, False, False


def _avc_length(extra):
    if len(extra) < 7 or extra[0] != 1 or extra[4] & 3 == 2:
        raise InvalidStream("无法解析 AVC 长度字段")
    try:
        units = _config(extra)
    except MediaInvalid:
        return 0
    if not {7, 8}.issubset({n[0] & 31 for n in units if len(n) > 1 and not n[0] & 128}):
        return 0
    return (extra[4] & 3) + 1


def _idr(data, length):
    # 按长度走一遍候选标签，不复制整帧或建立无界的 NAL 列表。
    if not length:
        return False
    pos, found = 0, False
    while pos < len(data):
        size = int.from_bytes(data[pos:pos + length], "big")
        pos += length
        if not 0 < size <= len(data) - pos or data[pos] & 128:
            return False
        kind = data[pos] & 31
        if 1 <= kind <= 4:
            return False
        if kind == 5:
            if size < 2 or not data[pos] & 96:
                return False
            found = True
        pos += size
    return found


class FlvSegmenter(Boundary):
    def __init__(self, **options):
        super().__init__(**options)
        self.buffer = bytearray()
        self.header = b""
        self.config = {}
        self.has_media = False
        self.has_audio_media = False
        self.pending_change = False
        self._video_config_changed = False
        self._awaiting_paired_audio_config = False
        self._audio_header_emitted = True
        self.avc_length = 0
        self.skipped_audio = self.skipped_video = 0
        self.wait_since = None
        self.wait_reason = ""

    def take_wait(self):
        if self.wait_since is None:
            return None
        result = (self.wait_reason, self.skipped_audio, self.skipped_video, self.clock() - self.wait_since)
        self.wait_since = None
        self.skipped_audio = self.skipped_video = 0
        return result

    def _tags(self, data):
        buf = self.buffer
        buf.extend(data)
        if not self.header:
            if len(buf) < 9:
                return
            offset = int.from_bytes(buf[5:9], "big")
            if buf[:4] != b"FLV\x01" or not 9 <= offset <= 4096:
                raise InvalidStream("FLV 文件头损坏")
            if len(buf) < offset + 4:
                return
            if any(buf[offset:offset + 4]):
                raise InvalidStream("首标签长度错误")
            self.header = bytes(buf[:offset + 4])
            del buf[:offset + 4]
        pos = 0
        try:
            while len(buf) - pos >= 11:
                end = pos + int.from_bytes(buf[pos + 1:pos + 4], "big") + 15
                if len(buf) < end:
                    break
                if int.from_bytes(buf[end - 4:end], "big") != end - pos - 4:
                    raise InvalidStream("FLV 标签长度错误")
                tag = bytes(buf[pos:end])
                pos = end
                yield tag
        finally:
            del buf[:pos]

    def feed(self, data):
        for tag in self._tags(data):
            kind = tag[0]
            payload = memoryview(tag)[11:-4]
            config, media, key = tag_type(kind, payload)
            cut = ""
            if config:
                if len(tag) > MIB:
                    raise InvalidStream("编码头过大")
                old = self.config.get(kind)
                if kind == 9:
                    self.avc_length = _avc_length(payload[5:])
                changed = not old or old[11:-4] != tag[11:-4]
                # 重放配置头时清零旧时间戳，不改媒体包时钟。
                normalized = tag[:4] + bytes(4) + tag[8:]
                self.config[kind] = normalized
                if self.has_media and changed:
                    if (
                        kind == 8
                        and self._awaiting_paired_audio_config
                        and not self.pending_change
                        and not self.has_audio_media
                    ):
                        # 跨切点视频头触发切段后、尚未写入本段首个音频包期间紧邻到达的新音频头：
                        # 直接更新当前段音频头并随段首写出，不触发第二次 pending_change 丢弃首段 GOP。
                        self._awaiting_paired_audio_config = False
                        self._audio_header_emitted = True
                        yield self.account(Block(normalized, False, ""))
                        if self.closed:
                            raise NoEntry()
                    else:
                        if kind == 9:
                            self._video_config_changed = True
                        elif kind == 8 and self.pending_change:
                            # 在下个关键帧切段之前新音频头已经随视频头一并到达，切段时直接写出完整新音视频头。
                            self._video_config_changed = False
                        self.pending_change = True
                continue
            waiting = not self.has_media or self.pending_change
            entry = (waiting or self.full_at is not None) and key and _idr(payload[5:], self.avc_length)
            if (waiting and not entry) or (kind == 8 and media and kind not in self.config):
                if media:
                    if self.wait_since is None:
                        self.wait_since = self.clock()
                        self.wait_reason = ("codec_change" if self.pending_change else
                                            "start" if not self.has_media else "missing_aac_config")
                    self.skipped_audio += kind == 8
                    self.skipped_video += kind == 9
                continue
            if self.pending_change:
                self.pending_change = False
                cut = "codec_change"
            elif entry and self.full_at is not None:
                cut = "size"
            if cut:
                self.has_audio_media = False
                if cut == "codec_change" and self._video_config_changed:
                    self._video_config_changed = False
                    # 仅在切段时尚有旧音频配置时暂缓写出旧音频头，等待紧邻配对新音频头或首个音频包。
                    self._awaiting_paired_audio_config = 8 in self.config
                    self._audio_header_emitted = not self._awaiting_paired_audio_config
                else:
                    self._video_config_changed = False
                    self._awaiting_paired_audio_config = False
                    self._audio_header_emitted = True
            elif entry and self._awaiting_paired_audio_config:
                # 已到下一个视频关键帧仍无音频配置切换，退出紧邻配对窗口。
                self._awaiting_paired_audio_config = False
            if cut or not self.has_media:
                if self._awaiting_paired_audio_config:
                    prefix = self.header + b"".join(v for k, v in self.config.items() if k != 8)
                else:
                    prefix = self.header + b"".join(self.config.values())
                tag = prefix + tag
            elif kind == 8 and media and not self._audio_header_emitted and 8 in self.config:
                # 音频配置实际未变更：首个音频包到达时补写旧音频头再写出音频包。
                tag = self.config[8] + tag
                self._audio_header_emitted = True
                self._awaiting_paired_audio_config = False
            self.has_media |= media
            if kind == 8 and media:
                self.has_audio_media = True
                self._awaiting_paired_audio_config = False
            yield self.account(Block(tag, media, cut))
            if self.closed:
                raise NoEntry()

    def finish(self):
        if self.buffer:
            raise InvalidStream("FLV 尾包不完整")


def scan_flv(source):
    scanner = FlvSegmenter(target=1 << 63)
    mixed = False
    while data := source.read(MIB):
        for block in scanner.feed(data):
            mixed |= bool(block.cut)
    scanner.finish()
    if scanner.skipped_audio or scanner.skipped_video or mixed:
        raise MissingEntry("原件含无入口媒体或混合配置")
    return scanner.has_media
