"""抖音查房回包的五档候选。只在查房管道和拉流任务内存中传递地址。"""
import json
import re
from urllib.parse import parse_qsl, urlsplit


LABELS = ("", "标清", "高清", "超清", "蓝光", "原画")
TIERS = {key: tier for tier, names in enumerate((
    (), ("ld", "sd1", "标清"), ("sd", "sd2", "高清", "540p"),
    ("hd", "hd1", "超清", "720p"), ("uhd", "full_hd1", "蓝光", "1080p"),
    ("origin", "original", "原画"),
)) for key in names}
CODECS = {"", "none", "264", "h264", "h.264", "avc", "avc1"}
PROTOCOLS = ("flv", "hls")


def _object(value):
    if isinstance(value, str):
        try:
            value = json.loads(value or "{}")
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def media_url(value):
    if not isinstance(value, str) or not value or any(ord(ch) <= 32 for ch in value):
        return False
    try:
        parsed = urlsplit(value)
        return (parsed.scheme in ("https", "http") and bool(parsed.hostname)
                and parsed.username is None and parsed.password is None and "\\" not in parsed.netloc)
    except ValueError:
        return False


def _is_audio_only_url(url):
    if not isinstance(url, str) or not url:
        return False
    try:
        query = urlsplit(url).query
    except ValueError:
        return False
    if not query:
        return False
    for key, value in parse_qsl(query, keep_blank_values=True):
        if key.lower() in ("only_audio", "audio_only") and value.strip().lower() in ("1", "true", "yes"):
            return True
    return False


def _is_audio_only_meta(*values):
    for obj in values:
        for k, v in obj.items():
            if k.lower() in ("audio_only", "only_audio") and str(v).lower() not in ("false", "0", "", "none"):
                return True
    return False


def _blocked(*values):
    for obj in values:
        for k, v in obj.items():
            k = k.lower()
            if k in ("disable", "enableencryption", "audio_only") and str(v).lower() not in ("false", "0", "", "none"):
                return True
            if k in ("vcodec", "v_codec", "video_codec", "videocodec", "codec") and str(v).lower() not in CODECS:
                return True
    return False


def _number(n):
    return min(int(n), 2**31 - 1) if str(n).isdecimal() and len(str(n)) <= 12 else 0


def _lines(group):
    if isinstance(group, list):
        for item in group:
            yield from _lines(item)
    elif isinstance(group, dict):
        if group.keys() & set(PROTOCOLS):
            yield group
        else:
            for value in group.values():
                if isinstance(value, (list, dict)):
                    yield from _lines(value)


def extract_stream_info(stream):
    """一次解析返回 (有效视频流候选列表, 是否确认全部有效拉流地址均为纯音频流)。"""
    stream = _object(stream)
    pull = _object(_object(stream.get("live_core_sdk_data")).get("pull_data"))
    qualities = {str(q.get("sdk_key", "")).lower(): q
                 for q in _object(pull.get("options")).get("qualities") or [] if isinstance(q, dict)}
    blocked, seen, best = set(), set(), {}
    records = []
    found_audio_only = False
    found_non_audio_media = False

    def collect(name, proto, url, meta, params, rejected, audio_only_meta=False):
        nonlocal found_audio_only, found_non_audio_media
        if not media_url(url):
            return
        if name in ("ao", "audio_only") or _is_audio_only_url(url) or audio_only_meta:
            found_audio_only = True
            blocked.add(url)
            return
        found_non_audio_media = True
        if rejected:
            blocked.add(url)
            return
        tier = TIERS.get(name) or TIERS.get(str(meta.get("name", "")).lower())
        if tier:
            resolution = params.get("resolution") or meta.get("resolution") or ""
            records.append(dict(tier=tier, protocol=proto, url=url, level=_number(meta.get("level")),
                                bitrate=_number(params.get("vbitrate") or params.get("v_bit_rate")
                                                or meta.get("v_bit_rate") or meta.get("bitrate")),
                                resolution=resolution if isinstance(resolution, str) and re.fullmatch(
                                    r"[0-9]{1,5}(?:[xX×*][0-9]{1,5}|[pP])", resolution) else ""))

    data = _object(_object(pull.get("stream_data")).get("data"))
    for name, group in data.items():
        name = name.lower()
        meta = qualities.get(name, {})
        group_obj = _object(group)
        for line in _lines(group):
            params = _object(line.get("sdk_params"))
            rejected = _blocked(meta, group_obj, line, params)
            audio_meta = _is_audio_only_meta(meta, group_obj, line, params)
            for proto in PROTOCOLS:
                collect(name, proto, line.get(proto), meta, params, rejected, audio_meta)

    # 先收齐全局禁用名单，旧字段不能把 SDK 已禁用的地址加回来。
    for proto, field in (("flv", "flv_pull_url"), ("hls", "hls_pull_url_map"),
                         ("hls", "m3u8_pull_url"), ("hls", "hls_pull_url")):
        mapping = stream.get(field)
        if isinstance(mapping, str):
            mapping = {stream.get("default_resolution") or "": mapping}
        for name, url in _object(mapping).items():
            name = name.lower()
            meta = qualities.get(name, {})
            collect(name, proto, url, meta, {}, _blocked(meta), _is_audio_only_meta(meta))

    for row in sorted(records, key=lambda x: (x["level"], x["bitrate"]), reverse=True):
        bucket = row["tier"], row["protocol"]
        if bucket not in best and row["url"] not in blocked and row["url"] not in seen:
            best[bucket] = row
            seen.add(row["url"])
    candidates = ordered(best.values(), 1, 5)
    stream_audio_only = bool(not candidates and found_audio_only and not found_non_audio_media)
    return candidates, stream_audio_only


def extract_candidates(stream):
    return extract_stream_info(stream)[0]


def tier_rank(row, min_tier, max_tier):
    if not 1 <= min_tier <= max_tier <= 5:
        raise ValueError("清晰度区间无效")
    tier = row["tier"]
    group = 1 if tier > max_tier else 2 if tier < min_tier else 0
    return group, tier if group == 1 else -tier, PROTOCOLS.index(row["protocol"])


def ordered(candidates, min_tier, max_tier):
    if not 1 <= min_tier <= max_tier <= 5:
        raise ValueError("清晰度区间无效")
    return sorted(
        (item for item in candidates if item.get("tier") in range(1, 6)
         and item.get("protocol") in PROTOCOLS and media_url(item.get("url"))
         and not _is_audio_only_url(item.get("url"))),
        key=lambda row: tier_rank(row, min_tier, max_tier),
    )


def response_bytes(response, budget=49152):
    """把整个响应连换行计入预算，保留基础房态。"""
    room = dict(response["room"])
    rows = room["stream_candidates"] = list(room.get("stream_candidates") or [])
    while True:
        line = json.dumps({**response, "room": room}, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
        if len(line) <= budget or not rows:
            return line
        rows.pop()
