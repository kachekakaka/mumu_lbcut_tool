"""伴随消息只认完整换行的有效记录。列表只缓存计数，不留历史消息正文。"""
from functools import lru_cache
import json
import math
import threading
from pathlib import Path


ALL_EVENT_TYPES = ("chat", "emoji_chat", "gift", "light_gift", "member", "social", "fansclub", "thousand_milestone", "pk")
_EVENT_TYPE_SET = frozenset(ALL_EVENT_TYPES)
TYPE_CODE = {name: index for index, name in enumerate(ALL_EVENT_TYPES)}


def message_key(event_type, mid):
    """T57 只折叠同类正整数编号，保留其余所有行。"""
    if not isinstance(mid, str) or not mid.isascii() or not mid.isdigit() or mid.startswith("0"):
        return None
    if len(mid) > 20:  # 超出协议整数范围时仍作精确字符串比较。
        return event_type, mid
    # 9 类事件需占低 4 位（<< 4），避免新增类型编码 8 与相邻 mid 的 chat 编码 0 碰撞。
    return (int(mid) << 4) | TYPE_CODE[event_type]


def parse_line(line: bytes):
    if not line.endswith(b"\n"):
        return None
    try:
        rec = json.loads(line.decode("utf-8"))
        if not isinstance(rec, dict) or rec.get("event_type") not in _EVENT_TYPE_SET:
            return None
        stamp = rec.get("received_at")
        if type(stamp) not in (int, float) or not math.isfinite(stamp):
            return None
        detail = rec.get("detail")
        if detail is not None and (not isinstance(detail, dict) or isinstance(detail.get("gift_id"), (list, dict))):
            return None
        sender = rec.get("sender")
        if sender is not None and not isinstance(sender, dict):
            return None
        recipient = rec.get("recipient")
        if recipient is not None and not isinstance(recipient, dict):
            return None
        if rec["event_type"] == "thousand_milestone":
            number = (detail or {}).get("milestone_no")
            if not (isinstance(number, str) and number.isascii() and number.isdigit()
                    and not number.startswith("0") and sender):
                return None
        return rec
    except (ValueError, OverflowError, RecursionError):
        return None


class _Count:
    def __init__(self):
        self.lock = threading.Lock()
        self.last = None
        self.offset = self.count = 0

    def read(self, path):
        with self.lock:
            try:
                stat = path.stat()
            except FileNotFoundError:
                self.last = None
                return 0
            stamp = stat.st_ino, stat.st_size, stat.st_mtime_ns
            if stamp == self.last:
                return self.count
            if not self.last or self.last[0] != stamp[0] or stamp[1] <= self.last[1]:
                self.count = self.offset = 0
            with path.open("rb") as stream:
                stream.seek(self.offset)
                while stream.tell() < stat.st_size:
                    line = stream.readline(stat.st_size - stream.tell())
                    if not line.endswith(b"\n"):
                        break
                    self.count += int(parse_line(line) is not None)
                    self.offset = stream.tell()
            self.last = stamp
            return self.count


@lru_cache(maxsize=1024)
def _counter(path: Path):
    return _Count()


def count_messages(path: Path):
    return _counter(path).read(path)


def separate_partial_line(stream):
    """保留损坏尾行原字节。加一个非法 JSON 字节，防止完整但未换行的残片被计入。"""
    if stream.seek(0, 2):
        stream.seek(-1, 2)
        if stream.read(1) != b"\n":
            stream.write(b"!\n")
