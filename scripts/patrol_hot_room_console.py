"""实机／高压录中控制台拟人只读巡检脚本（T146）。

按拟人节奏轮询访问运行中的控制台页面核心只读接口（系统状态、任务列表与详情、伴随热房概览、
公屏、游客权重排序、34 榜、PK 战局、跨主播搜观众），采样各接口 P50/P95/Max 耗时、HTTP
状态分布及目标控制台进程 RSS 曲线，用于验证“边录边看控制台绝不拖慢或卡死后台录制”。

示例：
    py -3.11 scripts/patrol_hot_room_console.py --base-url http://127.0.0.1:18076 --duration-sec 180 --interval-sec 3 --pid 12345 --out-json D:\\tmp\\mumu_lbcut_tool\\patrol.json
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys
import time
from typing import Any

import requests

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None


def _percentile(values: list[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(len(ordered) * ratio)))
    return round(ordered[idx], 2)


def _summarize_latencies(latencies: dict[str, list[float]]) -> dict[str, dict[str, Any]]:
    summary: dict[str, dict[str, Any]] = {}
    for name, vals in sorted(latencies.items()):
        summary[name] = {
            "count": len(vals),
            "p50_ms": _percentile(vals, 0.50),
            "p95_ms": _percentile(vals, 0.95),
            "max_ms": round(max(vals), 2) if vals else 0.0,
        }
    return summary


def run_patrol(
    *,
    base_url: str,
    duration_sec: float = 60.0,
    interval_sec: float = 3.0,
    timeout_sec: float = 15.0,
    pid: int | None = None,
    max_p95_ms: float | None = None,
    max_rounds: int | None = None,
) -> tuple[dict[str, Any], int]:
    root = base_url.rstrip("/")
    session = requests.Session()
    session.trust_env = False

    latencies: dict[str, list[float]] = defaultdict(list)
    status_counts: dict[str, Counter[str]] = defaultdict(Counter)
    errors: list[dict[str, Any]] = []
    rss_samples_mib: list[dict[str, float]] = []

    proc = None
    if pid is not None and psutil is not None:
        try:
            proc = psutil.Process(int(pid))
        except Exception as exc:
            errors.append({"endpoint": "psutil", "error": f"attach_pid_failed:{exc}"})

    started_at = time.time()
    mono_start = time.monotonic()
    deadline = mono_start + max(0.0, float(duration_sec))
    rounds = 0
    discovered_room: tuple[str, str] | None = None
    discovered_task: tuple[str, str] | None = None
    discovered_query: str = "大哥"

    def hit(name: str, path: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
        t0 = time.perf_counter()
        url = f"{root}{path}"
        try:
            resp = session.get(url, params=params, timeout=timeout_sec)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies[name].append(elapsed_ms)
            status_counts[name][str(resp.status_code)] += 1
            if resp.status_code >= 400:
                errors.append({
                    "round": rounds,
                    "endpoint": name,
                    "status": resp.status_code,
                    "elapsed_ms": round(elapsed_ms, 1),
                    "body": resp.text[:200],
                })
                return None
            return resp.json()
        except Exception as exc:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies[name].append(elapsed_ms)
            status_counts[name]["error"] += 1
            errors.append({
                "round": rounds,
                "endpoint": name,
                "error": repr(exc),
                "elapsed_ms": round(elapsed_ms, 1),
            })
            return None

    try:
        while True:
            rounds += 1
            round_t0 = time.monotonic()

            hit("system", "/api/system")
            tasks_resp = hit("tasks_active", "/api/tasks", {"active": "true", "limit": 50})
            items = (tasks_resp or {}).get("items") or []
            if not items:
                tasks_hist = hit("tasks_history", "/api/tasks", {"active": "false", "limit": 20})
                items = (tasks_hist or {}).get("items") or []
            if items:
                first_t = items[0]
                if first_t.get("target_id") and first_t.get("session_key"):
                    discovered_task = (str(first_t["target_id"]), str(first_t["session_key"]))
            if discovered_task:
                hit("task_detail", "/api/tasks/detail", {"target_id": discovered_task[0], "session_key": discovered_task[1]})

            rooms_resp = hit("companion_rooms", "/api/companion/rooms", {"limit": 50})
            room_items = (rooms_resp or {}).get("items") or []
            if room_items:
                ranked = sorted(
                    room_items,
                    key=lambda r: (1 if r.get("is_live") else 0, int(r.get("message_count") or 0)),
                    reverse=True,
                )
                top = ranked[0]
                if top.get("target_id") and top.get("room_id"):
                    discovered_room = (str(top["target_id"]), str(top["room_id"]))

            if discovered_room:
                tid, rid = discovered_room
                hit("room_summary", f"/api/companion/rooms/{tid}/{rid}/summary", {"bucket_sec": 60})
                hit(
                    "room_messages",
                    f"/api/companion/rooms/{tid}/{rid}/messages",
                    {"limit": 100, "offset": 0, "order": "desc"},
                )
                vis_resp = hit(
                    "room_visitors_weight",
                    f"/api/companion/rooms/{tid}/{rid}/visitors",
                    {"sort": "weight", "limit": 50, "offset": 0},
                )
                if vis_resp and vis_resp.get("items"):
                    first_v = vis_resp["items"][0]
                    q_candidate = first_v.get("uid") or first_v.get("nickname")
                    if isinstance(q_candidate, str) and q_candidate.strip():
                        discovered_query = q_candidate.strip()
                hit("room_ranks_34", f"/api/companion/rooms/{tid}/{rid}/ranks/audience34")
                hit("room_pk", f"/api/companion/rooms/{tid}/{rid}/pk")
                hit("visitor_search", "/api/companion/visitors/search", {"q": discovered_query, "limit": 20})

            if proc is not None:
                try:
                    rss_mib = round(proc.memory_info().rss / (1024 * 1024), 2)
                    rss_samples_mib.append({
                        "elapsed_sec": round(time.monotonic() - mono_start, 2),
                        "rss_mib": rss_mib,
                    })
                except Exception as exc:
                    errors.append({"round": rounds, "endpoint": "psutil_rss", "error": repr(exc)})

            if max_rounds is not None and rounds >= max_rounds:
                break
            now_mono = time.monotonic()
            if now_mono >= deadline:
                break
            sleep_for = min(max(0.05, interval_sec - (now_mono - round_t0)), max(0.0, deadline - now_mono))
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        session.close()

    ep_summary = _summarize_latencies(latencies)
    p95_violations: list[str] = []
    if max_p95_ms is not None:
        for name, stats in ep_summary.items():
            if stats["p95_ms"] > max_p95_ms:
                p95_violations.append(f"{name}:p95={stats['p95_ms']}ms>{max_p95_ms}ms")

    rss_summary: dict[str, Any] | None = None
    if rss_samples_mib:
        vals = [s["rss_mib"] for s in rss_samples_mib]
        rss_summary = {
            "samples": len(vals),
            "start_mib": vals[0],
            "end_mib": vals[-1],
            "min_mib": min(vals),
            "max_mib": max(vals),
            "delta_mib": round(vals[-1] - vals[0], 2),
        }

    report = {
        "base_url": root,
        "started_at": started_at,
        "elapsed_sec": round(time.monotonic() - mono_start, 2),
        "rounds": rounds,
        "target_room": list(discovered_room) if discovered_room else None,
        "endpoints": ep_summary,
        "status_counts": {k: dict(v) for k, v in sorted(status_counts.items())},
        "error_count": len(errors),
        "errors": errors[:30],
        "p95_violations": p95_violations,
        "rss": rss_summary,
        "rss_series": rss_samples_mib,
    }
    exit_code = 0 if (not errors and not p95_violations) else 1
    return report, exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="控制台拟人只读巡检与性能采样脚本（T146）")
    parser.add_argument("--base-url", default="http://127.0.0.1:18076", help="目标控制台根地址")
    parser.add_argument("--duration-sec", type=float, default=60.0, help="巡检总时长（秒）")
    parser.add_argument("--interval-sec", type=float, default=3.0, help="每轮巡检间隔（秒）")
    parser.add_argument("--timeout-sec", type=float, default=15.0, help="单请求超时（秒）")
    parser.add_argument("--pid", type=int, default=None, help="可选：目标控制台进程 PID（采样 RSS）")
    parser.add_argument("--max-p95-ms", type=float, default=None, help="可选：单接口 P95 上限（毫秒）")
    parser.add_argument("--max-rounds", type=int, default=None, help="可选：最多执行轮数")
    parser.add_argument("--out-json", type=Path, default=None, help="可选：JSON 报告输出路径（建议放在仓外临时目录）")
    args = parser.parse_args(argv)

    report, rc = run_patrol(
        base_url=args.base_url,
        duration_sec=args.duration_sec,
        interval_sec=args.interval_sec,
        timeout_sec=args.timeout_sec,
        pid=args.pid,
        max_p95_ms=args.max_p95_ms,
        max_rounds=args.max_rounds,
    )
    if args.out_json is not None:
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        f"[巡检完成] rounds={report['rounds']} elapsed={report['elapsed_sec']}s "
        f"errors={report['error_count']} violations={len(report['p95_violations'])}"
    )
    for name, stats in report["endpoints"].items():
        print(
            f"  - {name:22s} n={stats['count']:3d} "
            f"p50={stats['p50_ms']:6.1f}ms p95={stats['p95_ms']:6.1f}ms max={stats['max_ms']:6.1f}ms"
        )
    if report["rss"]:
        r = report["rss"]
        print(
            f"  - RSS(PID={args.pid}): start={r['start_mib']}MiB end={r['end_mib']}MiB "
            f"max={r['max_mib']}MiB delta={r['delta_mib']:+.2f}MiB"
        )
    if report["errors"]:
        print(f"  ! 首个错误: {report['errors'][0]}")
    if report["p95_violations"]:
        print(f"  ! P95 超限: {', '.join(report['p95_violations'])}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
