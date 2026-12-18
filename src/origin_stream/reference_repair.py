"""仅处理已确认的短过渡参考帧冲突，拒绝重编码和尾帧重建。"""
from itertools import zip_longest
from fractions import Fraction

EXTRA = bytes.fromhex("01640028ffe1001a67640028acd9404403c79784000003000400000300b03c60c65801000468efbcb0")
ERROR = "illegal short term buffer state detected"


def _escape(data, encode):
    result = bytearray()
    zeros = 0
    for value in data:
        if zeros == 2:
            if not encode and value == 3:
                zeros = 0
                continue
            if encode and value <= 3:
                result.append(3)
                zeros = 0
        result.append(value)
        zeros = zeros + 1 if value == 0 else 0
    return bytes(result)


def patch_packet(data):
    if len(data) < 11 or int.from_bytes(data[:4], "big") != len(data) - 4:
        return None
    original = _escape(data[4:], False)
    if not original.startswith(bytes.fromhex("419a231893ff")):
        return None
    # 仅替换参考帧管理位，显式释放上一次同号短期参考帧，保留 CABAC 原文。
    bits = f"{int.from_bytes(original[:6], 'big'):048b}"
    header = (bits[:31] + "10100000100001" + bits[32:41]).ljust(56, "1")
    changed = int(header, 2).to_bytes(7, "big") + original[6:]
    nal = _escape(changed, True)
    if _escape(nal, False)[7:] != original[6:]:
        raise ValueError("熵编码内容改变")
    return len(nal).to_bytes(4, "big") + nal


def approved(av, path, decode_errors):
    if path.stat().st_size > 16 * 1024 ** 2:
        return None
    with av.open(str(path)) as c:
        if not c.duration or c.duration > 10 * av.time_base or c.streams.video[0].codec_context.extradata != EXTRA:
            return None
        packets = []
        for p in c.demux(video=0):
            if p.size:
                packets.append(bytes(p))
                if len(packets) > 30:
                    return None
    if len(packets) < 3 or len(packets[1]) != 78 or packets[1][4:8] != bytes.fromhex("419a2111"):
        return None
    changed = patch_packet(packets[2])
    if changed:
        errors = decode_errors(path)
        if len(errors) == 1 and ERROR in errors[0]:
            return changed
    return None


def _pixels(frame):
    if frame.format.name != "yuv420p":
        raise ValueError("不支持的像素格式")
    def plane_bytes(p):
        raw = memoryview(p)
        return b"".join(raw[y * p.line_size:y * p.line_size + p.width] for y in range(p.height))
    return frame.width, frame.height, tuple(map(plane_bytes, frame.planes))


def compare_frames(av, original, fixed, offset):
    right_target = str(fixed) if not hasattr(fixed, "read") else fixed
    with av.open(str(original)) as left, av.open(right_target) as right:
        left.streams.video[0].thread_count = right.streams.video[0].thread_count = 1
        count = 0
        for a, b in zip_longest(left.decode(video=0), right.decode(video=0)):
            if a is None or b is None or _pixels(a) != _pixels(b):
                raise ValueError("参考帧修补前后像素不同")
            if abs(a.pts * a.time_base + offset - b.pts * b.time_base) > Fraction(1, 90000):
                raise ValueError("参考帧修补前后时钟不同")
            count += 1
        if not count:
            raise ValueError("没有可核对的帧")
        return count
