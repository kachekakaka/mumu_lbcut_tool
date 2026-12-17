"""HLS 仅收完整的 MPEG-TS 分片，不按扩展名或播放列表声明猜测关键帧。"""
from collections import deque
from dataclasses import dataclass
import posixpath
import re
from urllib.parse import urljoin, urlsplit

from .flv_segmenter import Block, Boundary, InvalidStream, NoEntry
from .quality import media_url


@dataclass(frozen=True)
class Fragment:
    seq: int
    url: str
    discontinuity: bool

    @property
    def key(self):
        return self.seq, posixpath.normpath(urlsplit(self.url).path)


def playlist(base, content):
    lines = content.lstrip("\ufeff \t\r\n").splitlines()
    if not lines or lines[0].strip() != "#EXTM3U":
        raise InvalidStream("无效播放列表")
    result, seq, changed = [], 0, False
    for line in map(str.strip, lines[1:]):
        if line.startswith(("#EXT-X-KEY:", "#EXT-X-SESSION-KEY:", "#EXT-X-MAP:", "#EXT-X-BYTERANGE:",
                            "#EXT-X-STREAM-INF:", "#EXT-X-I-FRAMES-ONLY")):
            raise InvalidStream("不支持加密、索引或非 TS 播放列表")
        if line.startswith("#EXT-X-MEDIA-SEQUENCE:"):
            raw = line.split(":", 1)[1]
            if not raw.isdecimal() or result:
                raise InvalidStream("无效的媒体序号")
            seq = int(raw)
        elif line == "#EXT-X-DISCONTINUITY":
            changed = True
        elif line and not line.startswith("#"):
            url = urljoin(base, line)
            if not media_url(url):
                raise InvalidStream("分片地址无效")
            result.append(Fragment(seq, url, changed))
            seq += 1
            changed = False
    return result


def _packets(data):
    if not data or len(data) % 188:
        raise InvalidStream("TS 分片不完整")
    for off in range(0, len(data), 188):
        if data[off] != 0x47 or data[off + 1] & 0x80 or data[off + 3] & 0xc0:
            raise InvalidStream("TS 同步、加密或错误标志异常")
        flags = data[off + 3] >> 4
        start = off + 4 + (1 + data[off + 4] if flags & 2 else 0)
        if not flags or start > off + 188 or (flags & 1 and start == off + 188):
            raise InvalidStream("TS 自适应字段损坏")
        if flags & 1:
            yield ((data[off + 1] & 31) << 8) | data[off + 2], bool(data[off + 1] & 64), data[start:off + 188]


def _section(payload, kind):
    raw = payload[1 + payload[0]:]
    if len(raw) < 8 or raw[0] != kind:
        raise InvalidStream("缺少有效的节目表")
    length = 3 + ((raw[1] & 15) << 8 | raw[2])
    if length > len(raw) or length < 12:
        raise InvalidStream("节目表不完整")
    return raw[:length - 4]


class Transport:
    """只扫描包头、节目表及首个视频访问单元，避免逐帧解码。"""
    def __init__(self):
        self.pmt = self.video = self.audio = None

    def inspect(self, data):
        pat = pmt = media = False
        video = bytearray()
        for pid, first, packet in _packets(data):
            if first and pid == 0:
                sec = _section(packet, 0)
                for i in range(8, len(sec) - 3, 4):
                    if sec[i] or sec[i + 1]:
                        self.pmt = (sec[i + 2] & 31) << 8 | sec[i + 3]
                        pat = True
                        break
            elif first and pid == self.pmt:
                sec = _section(packet, 2)
                i = 12 + ((sec[10] & 15) << 8 | sec[11])
                self.video = self.audio = None
                while i + 5 <= len(sec):
                    stream = (sec[i + 1] & 31) << 8 | sec[i + 2]
                    if sec[i] == 0x1b:
                        self.video = stream
                    elif sec[i] == 0x0f:
                        self.audio = stream
                    i += 5 + ((sec[i + 3] & 15) << 8 | sec[i + 4])
                if self.video is None:
                    raise InvalidStream("TS 无 AVC 视频")
                pmt = pat
            elif pid in (self.video, self.audio):
                if first:
                    if len(packet) < 9 or packet[:3] != b"\0\0\1":
                        raise InvalidStream("PES 包头无效")
                    packet = packet[9 + packet[8]:]
                media |= bool(packet)
                if pid == self.video and len(video) < 65536:
                    video.extend(packet)
        types = [m[1][0] & 31 for m in re.finditer(rb"\x00\x00\x01(.)", video, re.S)]
        first_slice = next((i for i, kind in enumerate(types) if 1 <= kind <= 5), None)
        independent = (pmt and first_slice is not None and types[first_slice] == 5
                       and {7, 8}.issubset(types[:first_slice]))
        return media, independent


class HlsSegmenter(Boundary):
    def __init__(self, **options):
        super().__init__(**options)
        self.transport = Transport()
        self.recent = deque(maxlen=2048)
        self.last = None
        self.has_media = False
        self.reset = False

    def pending(self, fragments):
        # 整个滑窗落在旧序号之前且没有重叠时，节点已重置序号。
        if (self.last is not None and fragments and fragments[-1].seq <= self.last
                and not any(item.key in self.recent for item in fragments)):
            self.last = None
            self.recent.clear()
            self.transport = Transport()
            self.reset = True
        for item in fragments:
            if self.last is not None and item.seq <= self.last:
                continue
            if item.key not in self.recent:
                yield item

    def accept(self, item, data):
        if self.closed:
            raise NoEntry()
        if self.last is not None and item.seq <= self.last:
            return None
        media, independent = self.transport.inspect(data)
        if not media:
            raise InvalidStream("TS 无媒体")
        gap = 0 if self.last is None else max(0, item.seq - self.last - 1)
        changed = self.reset or (self.last is not None and item.discontinuity)
        self.reset = False
        cut = "gap" if gap else "discontinuity" if changed else ""
        if not cut and self.full_at is not None and independent:
            cut = "size"
        self.recent.append(item.key)
        self.last = item.seq
        self.has_media = True
        return self.account(Block(data, True, cut, gap, changed))


def scan_ts(source):
    transport = Transport()
    media = False
    while data := source.read(188 * 4096):
        present, _ = transport.inspect(data)
        media |= present
    return media
