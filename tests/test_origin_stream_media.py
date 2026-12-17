"""查房字段、完整 Tag 与实际 TS 边界。"""
import io
import json
import subprocess

import pytest

from src.origin_stream import GIB, MIB
from src.origin_stream.flv_segmenter import Block, FlvSegmenter, InvalidStream, MissingEntry, NoEntry, scan_flv
from src.origin_stream.reference_repair import EXTRA
from src.origin_stream.hls_recorder import HlsSegmenter, Fragment, playlist, scan_ts
from src.origin_stream.quality import extract_candidates, ordered, response_bytes


def candidate(tier, proto="flv"):
    return dict(tier=tier, protocol=proto, url=f"https://cdn.example/{tier}.{proto}", resolution="",
                level=1, bitrate=8000 if proto == "hls" else 6000)


@pytest.mark.parametrize("low,high,tiers", [(2, 3, [3, 2, 4, 5, 1]), (3, 3, [3, 4, 5, 2, 1]),
                                           (5, 5, [5, 4, 3, 2, 1])])
def test_order(low, high, tiers):
    all_rows = [candidate(i, proto) for i in range(6) for proto in ("hls", "flv")]
    assert ordered(all_rows, low, high) == [candidate(i, p) for i in tiers for p in ("flv", "hls")]
    assert ordered([r for r in all_rows if r["tier"] != 3], 3, 3)[0]["tier"] == 4


def test_buckets_and_blacklist():
    data = {"origin": {"backup": [{"flv": f"https://c/{i}", "sdk_params": json.dumps({"vbitrate": i})}
                                   for i in range(18)], "main": {"hls": "https://c/master"}},
            "hd": {"main": {"flv": "https://c/disabled"}},
            "sd": {"main": {"flv": "https://c/enc", "enableEncryption": True}},
            "ld": {"main": {"flv": "https://c/hevc", "sdk_params": '{"VCodec":"h265"}'}},
            "ao": {"main": {"flv": "https://c/ao"}},
            "bogus": {"main": {"flv": "https://c/unknown"}}}
    pull = {"options": {"qualities": [{"sdk_key": "hd", "disable": 1}]}, "stream_data": json.dumps({"data": data})}
    result = extract_candidates({"live_core_sdk_data": {"pull_data": pull},
                                 "flv_pull_url": {"FULL_HD1": "https://c/disabled", "HD1": "https://c/enc",
                                                  "SD1": "https://c/low", "SD2": "https://c/ao"},
                                 "hls_pull_url_map": {"HD1": "https://c/hevc", "SD2": "https://c/middle"}})
    assert [(r["tier"], r["url"]) for r in result] == [
        (5, "https://c/17"), (5, "https://c/master"), (2, "https://c/middle"), (1, "https://c/low")]
    result.append(dict(candidate(1), url="https://c/" + "签" * 20000))
    line = response_bytes({"room": {"title": "中文", "stream_candidates": result}, "error": None})
    assert line.endswith(b"\n") and len(line) <= 49152
    assert json.loads(line)["room"]["stream_candidates"] == result[:-1]


HEADER = b"FLV\x01\x05" + (9).to_bytes(4, "big") + bytes(4)


def tag(payload, kind=9, stamp=0):
    raw = bytes([kind]) + len(payload).to_bytes(3, "big") + stamp.to_bytes(3, "big") + bytes(4) + payload
    return raw + len(raw).to_bytes(4, "big")


AVC = tag(b"\x17\0\0\0\0" + EXTRA)
AAC = tag(b"\xaf\0abc", 8)
KEY = tag(b"\x17\1\0\0\0\0\0\0\2\x65\x88")
DELTA = tag(b"\x27\1\0\0\0\0\0\0\1\x41")
END = tag(b"\x17\2\0\0\0")
EMPTY = HEADER + tag(b"onMetaData", 18) + AVC + AAC


def test_empty_half_aac_and_codec_change():
    parser = FlvSegmenter()
    assert not list(parser.feed(EMPTY + END + KEY[:-1])) and not parser.has_media
    with pytest.raises(InvalidStream):
        parser.finish()
    assert list(parser.feed(KEY[-1:])) == [Block(HEADER + AVC + AAC + KEY, True)]
    assert not scan_flv(io.BytesIO(EMPTY + END))
    with pytest.raises(MissingEntry):
        scan_flv(io.BytesIO(EMPTY + tag(b"\xaf\1a", 8)))
    changed = tag(b"\xaf\0xyz", 8)
    blocks = list(parser.feed(changed + KEY))
    assert blocks == [Block(HEADER + AVC + changed + KEY, True, "codec_change")] and parser.has_media
    with pytest.raises(InvalidStream):
        scan_flv(io.BytesIO(EMPTY + KEY[:-2]))


def test_back_to_back_codec_change_only_emits_final_headers_with_media():
    parser = FlvSegmenter()
    list(parser.feed(EMPTY + KEY))
    avc2, aac2 = tag(b"\x17\0\0\0\0" + EXTRA[:-1] + b"\x81"), tag(b"\xaf\0new", 8)
    assert not list(parser.feed(avc2 + aac2 + END + tag(b"\xaf\1a", 8) + DELTA))
    assert list(parser.feed(KEY)) == [Block(HEADER + avc2 + aac2 + KEY, True, "codec_change")]


def test_t56clouda_audio_first_only_opens_one_segment():
    p = FlvSegmenter()
    early = HEADER + AAC + b"".join(tag(b"\xaf\1a", 8, 21*i) for i in range(9))
    assert not list(p.feed(early + KEY + AVC + DELTA))
    assert not p.pending_change and not p.size and not p.has_media
    assert list(p.feed(KEY)) == [Block(HEADER + AAC + AVC + KEY, True)]
    assert p.take_wait()[:3] == ("start", 9, 2)
    assert not p.take_wait()
    assert not list(p.feed(AVC + AAC))
    assert list(p.feed(DELTA)) == [Block(DELTA, True)]
    with pytest.raises(MissingEntry):
        scan_flv(io.BytesIO(early + AVC + KEY))


@pytest.mark.parametrize("nal", [b"\x06\x80", b"\x41\x88", b"\x65", b"\x65\x80\0", b"\xe5\x88"])
def test_false_key_waits_but_does_not_drop_at_size_boundary(nal):
    fake = tag(b"\x17\1\0\0\0\0\0\0\2" + nal)
    p = FlvSegmenter(target=1)
    assert not list(p.feed(HEADER + AVC + fake))
    assert list(p.feed(KEY)) == [Block(HEADER + AVC + KEY, True)]
    assert list(p.feed(fake)) == [Block(fake, True)]
    assert list(p.feed(KEY))[0].cut == "size"
    assert not list(p.feed(AAC + fake + DELTA))
    assert list(p.feed(KEY)) == [Block(HEADER + AVC + AAC + KEY, True, "codec_change")]


@pytest.mark.parametrize("extra", [EXTRA[:6], b"\x02" + EXTRA[1:], EXTRA[:4] + b"\xfe" + EXTRA[5:]])
def test_bad_avc_length_is_invalid(extra):
    with pytest.raises(InvalidStream):
        list(FlvSegmenter().feed(HEADER + tag(b"\x17\0\0\0\0" + extra)))


def test_avc_parameters_and_length_are_required_for_entry():
    p = FlvSegmenter()
    assert not list(p.feed(HEADER + tag(b"\x17\0\0\0\0" + EXTRA[:8]) + KEY))
    short = tag(b"\x17\0\0\0\0" + EXTRA[:4] + b"\xfd" + EXTRA[5:])
    sei_idr = tag(b"\x17\1\0\0\0\0\2\x06\x80\0\2\x65\x88")
    assert list(p.feed(short + sei_idr)) == [Block(HEADER + short + sei_idr, True)]


def test_sdk_variations_and_unused_backup_url():
    data = {"hd": {"main": {"flv": "https://c/a", "sdk_params": {"v_codec": "h265"}}},
            "origin": {"main": {"flv": "https://c/b", "sdk_params": {"v_bit_rate": 500}},
                       "backup": {"flv": "https://c/c", "sdk_params": {"v_bit_rate": 300}}}}
    stream = dict(default_resolution="HD1", hls_pull_url="https://c/d",
                  flv_pull_url={"SD1": "https://c/c", "HD1": "https://c/a"},
                  live_core_sdk_data={"pull_data": {"stream_data": {"data": data}}})
    values = extract_candidates(stream)
    assert [(r["tier"], r["url"]) for r in values] == [(5, "https://c/b"), (3, "https://c/d"), (1, "https://c/c")]
    assert values[0]["bitrate"] == 500
    stream["live_core_sdk_data"]["pull_data"]["stream_data"] = "{"
    assert any(row["url"] == "https://c/d" for row in extract_candidates(stream))


@pytest.mark.parametrize("reason", ["size", "bytes", "time"])
def test_real_flv_limits_without_gigabyte_allocation(reason):
    now = [0]
    p = FlvSegmenter(clock=lambda: now[0])
    list(p.feed(EMPTY + KEY))
    p.size = 3 * GIB - len(DELTA)
    assert not list(p.feed(DELTA))[0].cut
    assert p.full_at == 0 and not list(p.feed(END))[0].cut
    if reason == "size":
        assert not list(p.feed(KEY[:-1]))
        assert list(p.feed(KEY[-1:])) == [Block(HEADER + AVC + AAC + KEY, True, "size")]
        return
    if reason == "bytes":
        p.size = 3 * GIB + 128 * MIB - len(DELTA)
    else:
        now[0] = 120
    blocks = []
    with pytest.raises(NoEntry):
        blocks.extend(p.feed(DELTA + KEY))
    assert len(blocks) == 1 and blocks[0].forced and not blocks[0].cut


@pytest.fixture(scope="module")
def ts(media_tools, tmp_path_factory):
    path = tmp_path_factory.mktemp("ts") / "seg.ts"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=96x64:r=10:d=1",
                    "-c:v", "libx264", "-bf", "0", "-f", "mpegts", path], check=True, timeout=20)
    return path.read_bytes()


def test_playlist_rejections_and_window(ts):
    base = "https://cdn.example/live/index.m3u8"
    for directive in ("KEY:METHOD=AES-128", "MAP:URI=a", "BYTERANGE:1@0", "STREAM-INF:BANDWIDTH=1"):
        with pytest.raises(InvalidStream):
            playlist(base, f"#EXTM3U\n#EXT-X-{directive}\na")
    listing = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:7\n7.ts\n#EXT-X-DISCONTINUITY\n8.ts?k=new\n"
    a, b = playlist(base, listing)
    p = HlsSegmenter()
    assert scan_ts(io.BytesIO(ts))
    assert p.accept(a, ts).media
    with pytest.raises(InvalidStream):
        p.accept(b, ts[:-1])
    assert list(p.pending([a, b])) == [b]
    block = p.accept(b, ts)
    assert block.cut == "discontinuity" and block.discontinuity and not block.missed
    assert not list(p.pending(playlist(base, listing.replace("new", "another"))))
    gap = p.accept(Fragment(12, "https://cdn.example/12", False), ts)
    assert gap.cut == "gap" and gap.missed == 3 and not gap.discontinuity
    assert p.recent.maxlen == 2048


@pytest.mark.parametrize("reason", ["size", "bytes", "time"])
def test_ts_boundary_requires_pat_pmt_and_idr(ts, reason):
    now = [0]
    p = HlsSegmenter(clock=lambda: now[0])
    p.size = 3 * GIB - len(ts)
    p.accept(Fragment(0, "https://c/0", False), ts)
    assert p.full_at == 0
    if reason == "size":
        assert p.accept(Fragment(1, "https://c/1", False), ts).cut == "size"
        return
    no_tables = b"".join(ts[i:i + 188] for i in range(0, len(ts), 188)
                         if ((ts[i+1] & 31) << 8 | ts[i+2]) == p.transport.video)
    if reason == "time":
        now[0] = 120
    else:
        p.size += 128 * MIB - len(no_tables)
    forced = p.accept(Fragment(1, "https://c/1", False), no_tables)
    assert forced.forced and not forced.cut
    with pytest.raises(NoEntry):
        p.accept(Fragment(2, "https://c/2", False), ts)
