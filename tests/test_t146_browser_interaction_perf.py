"""T146 控制台真实浏览器互动性能护栏与实机巡检脚本冒烟测试。

通过 Python Playwright + 系统无头 Edge（channel='msedge'）直连进程内隔离 FastAPI 控制台
挂载的真实 `web/dist` 前端产物，在大热房数据集（默认 2 万消息 / 5 千人，MUMU_HEAVY_STRESS=1 时
升级为 20 万消息 / 5 万人 + 20 局 PK + 失败原始流分卷）下逐项操作并计时，断言零报错、零断连、
DOM 节点数有界且交互延迟处于预算内。
"""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import time

import pytest

from console_helpers import TestRuntime, serve_http
from fixtures.stress_room_builder import build_hot_room_dataset, heavy_mode_enabled
from scripts.patrol_hot_room_console import main as patrol_main, run_patrol
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
WEB_DIST = REPO_ROOT / "web" / "dist"


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * 0.95))
    return ordered[idx]


def test_t146_browser_hot_room_interaction_perf_and_ui_guards(tmp_path: Path):
    """真实 Edge 浏览器加载 web/dist 对大热房页面逐项交互：零报错、零 5xx、DOM 有界、耗时受控。"""
    if importlib.util.find_spec("playwright") is None:
        pytest.skip("当前环境未安装 playwright，跳过浏览器互动性能测试")
    if not (WEB_DIST / "index.html").is_file():
        pytest.skip("web/dist 尚未构建（请先运行 cd web && npm run build）")

    from playwright.sync_api import sync_playwright

    heavy = heavy_mode_enabled()
    msg_n = 200_000 if heavy else 20_000
    vis_n = 50_000 if heavy else 5_000
    pk_n = 20 if heavy else 5
    pk_scores = 240 if heavy else 120
    sealed_n = 2 if heavy else 1

    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    cfg = ServerConfig(data_dir=data_dir, output_dir=media_dir, instances=[0], static_root=WEB_DIST)
    app = create_app(cfg, runtime=runtime)

    ds = build_hot_room_dataset(
        store,
        data_dir,
        media_dir,
        message_count=msg_n,
        visitor_count=vis_n,
        pk_battles=pk_n,
        pk_scores_per_battle=pk_scores,
        extra_sealed_rooms=sealed_n,
        include_failed_origin=True,
    )
    live = ds["live"]
    tid, rid, skey = live["target_id"], live["room_id"], live["session_key"]

    page_errors: list[str] = []
    console_errors: list[str] = []
    http_errors: list[str] = []
    timings_ms: dict[str, float] = {}

    try:
        with serve_http(app, lifespan="off") as base_url:
            with sync_playwright() as p:
                try:
                    browser = p.chromium.launch(channel="msedge", headless=True)
                except Exception as exc:  # pragma: no cover - 仅在无 Edge 环境的 CI 跳过
                    pytest.skip(f"当前系统无法启动无头 Edge: {exc}")

                context = browser.new_context(viewport={"width": 1440, "height": 900})
                try:
                    page = context.new_page()
                    page.set_default_timeout(15_000)

                    page.on("pageerror", lambda err: page_errors.append(str(err)))
                    page.on(
                        "console",
                        lambda msg: console_errors.append(f"{msg.text} ({msg.location.get('url', '')})")
                        if msg.type == "error" and not str(msg.location.get("url", "")).endswith("/favicon.ico")
                        else None,
                    )
                    page.on(
                        "response",
                        lambda resp: http_errors.append(f"{resp.status} {resp.url}")
                        if resp.status >= 400 and not resp.url.endswith("/favicon.ico")
                        else None,
                    )

                    # 1. 房间数据页冷开首屏渲染（KPI 指标条 + 互动公屏 + 实时 PK 条）
                    t0 = time.perf_counter()
                    page.goto(f"{base_url}/rooms/{tid}/{rid}", wait_until="domcontentloaded")
                    page.locator(".kpi-strip").wait_for(state="visible")
                    page.locator(".danmu-row").first.wait_for(state="visible")
                    page.get_by_text("连接正常").wait_for(state="visible")
                    timings_ms["cold_open_rooms"] = round((time.perf_counter() - t0) * 1000.0, 1)
                    assert page.get_by_text("无法连接调度服务").count() == 0

                    # 2. 公屏筛选、翻页与关键词搜索
                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/messages" in r.url and r.status == 200):
                        page.get_by_role("button", name="仅聊天").click()
                    page.locator(".danmu-row").first.wait_for(state="visible")
                    timings_ms["feed_preset_chat"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/messages" in r.url and "offset=100" in r.url and r.status == 200):
                        page.locator(".wb-feed-pane .wb-pane-foot .el-pagination .btn-next").click()
                    timings_ms["feed_page_2"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    search_input = page.locator(".feed-search-input input")
                    search_input.fill("666主播加油")
                    with page.expect_response(lambda r: "/messages" in r.url and "666" in r.url and r.status == 200):
                        search_input.press("Enter")
                    page.locator(".danmu-row").first.wait_for(state="visible")
                    timings_ms["feed_keyword_search"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    search_input.fill("")
                    with page.expect_response(lambda r: "/messages" in r.url and r.status == 200):
                        page.get_by_role("button", name="精华").click()

                    # 3. 房间游客：默认按互动权重 -> 按最近活动 -> 切回权重 -> 仅看活跃 -> 翻页 -> 游客资料卡弹窗
                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitors" in r.url and "sort=weight" in r.url and r.status == 200):
                        page.get_by_role("button", name="房间游客").click()
                    page.locator(".visitor-compact-row").first.wait_for(state="visible")
                    timings_ms["visitors_weight_open"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitors" in r.url and "sort=recent" in r.url and r.status == 200):
                        page.get_by_role("button", name="按最近活动").click()
                    timings_ms["visitors_sort_recent"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitors" in r.url and "sort=weight" in r.url and r.status == 200):
                        page.get_by_role("button", name="按互动权重").click()
                    timings_ms["visitors_sort_weight_again"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitors" in r.url and "active_only=true" in r.url and r.status == 200):
                        page.locator(".visitor-active-toggle input[type='checkbox']").check()
                    timings_ms["visitors_active_only"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    # 游客列表翻到第 2 页
                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitors" in r.url and "offset=50" in r.url and r.status == 200):
                        page.locator(".wb-rank-pane .wb-pane-foot .el-pagination .btn-next").click()
                    timings_ms["visitors_page_2"] = round((time.perf_counter() - t0) * 1000.0, 1)
                    assert page.locator(".visitor-compact-row").count() <= 50

                    # 打开游客信息卡片弹窗并关闭
                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/visitor-card" in r.url and r.status == 200):
                        page.locator(".visitor-compact-row .user-filter-link").first.click()
                    page.locator(".el-dialog").wait_for(state="visible")
                    timings_ms["visitor_card_open"] = round((time.perf_counter() - t0) * 1000.0, 1)
                    page.keyboard.press("Escape")
                    page.locator(".el-dialog").wait_for(state="hidden")

                    # 4. 三榜切换 + 多局 PK 战局连切
                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/ranks/audience34" in r.url and r.status == 200):
                        page.get_by_role("button", name="34 榜单").click()
                    with page.expect_response(lambda r: "/ranks/audience30" in r.url and r.status == 200):
                        page.get_by_role("button", name="30 榜单").click()
                    with page.expect_response(lambda r: "/ranks/thousand" in r.url and r.status == 200):
                        page.get_by_role("button", name="千钻排行").click()
                    timings_ms["ranks_triple_switch"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    with page.expect_response(lambda r: "/pk" in r.url and r.status == 200):
                        page.locator(".seg-pill", has_text="PK 战局").click()
                    page.locator(".pk-panel-root .pk-battle-select").wait_for(state="visible")
                    timings_ms["pk_open"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    # 在下拉框切换另一局战局
                    t0 = time.perf_counter()
                    page.locator(".pk-battle-select").click()
                    options = page.locator(".el-select-dropdown__item:visible")
                    if options.count() >= 2:
                        with page.expect_response(lambda r: "/pk" in r.url and "battle_id=" in r.url and r.status == 200):
                            options.nth(1).click()
                    timings_ms["pk_battle_switch"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    # 5. 跨场搜观众抽屉：精确 UID + 单字模糊搜索
                    t0 = time.perf_counter()
                    page.get_by_role("button", name="跨场搜观众").click()
                    drawer_input = page.locator(".vs-search-row input")
                    drawer_input.wait_for(state="visible")
                    drawer_input.fill(ds["sample_uid"])
                    with page.expect_response(lambda r: "/visitors/search" in r.url and r.status == 200):
                        drawer_input.press("Enter")
                    timings_ms["cross_search_exact_uid"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    t0 = time.perf_counter()
                    drawer_input.fill("热")
                    with page.expect_response(lambda r: "/visitors/search" in r.url and r.status == 200):
                        drawer_input.press("Enter")
                    timings_ms["cross_search_fuzzy"] = round((time.perf_counter() - t0) * 1000.0, 1)
                    page.keyboard.press("Escape")

                    # 6. 任务详情页：核验失败原始流分卷的「重试合卷」可见、非 8000 隔离端口按本机权限隐藏「清理源段」（同时核验切离房间页后停止房间轮询）
                    room_reqs_after_leave: list[str] = []
                    t0 = time.perf_counter()
                    page.goto(
                        f"{base_url}/jobs?active=true&target_id={tid}&session_key={skey}",
                        wait_until="domcontentloaded",
                    )
                    page.get_by_text("原始流旁路录制").wait_for(state="visible")
                    page.on(
                        "request",
                        lambda req: room_reqs_after_leave.append(req.url)
                        if f"/api/companion/rooms/{tid}/{rid}/" in req.url
                        else None,
                    )
                    retry_btn = page.get_by_role("button", name="重试合卷")
                    cleanup_btn = page.get_by_role("button", name="清理源段")
                    retry_btn.wait_for(state="visible")
                    assert cleanup_btn.count() == 0
                    timings_ms["task_detail_failed_origin"] = round((time.perf_counter() - t0) * 1000.0, 1)

                    # 7. DOM 节点数有界 + 切离房间页无残留房间轮询
                    dom_nodes = page.evaluate("() => document.querySelectorAll('*').length")
                    assert not room_reqs_after_leave, f"切离房间页后仍有房间数据轮询: {room_reqs_after_leave}"
                finally:
                    context.close()
                    browser.close()

        tier = "HEAVY" if heavy else "FAST"
        interactive_vals = [v for k, v in timings_ms.items() if k != "cold_open_rooms"]
        p95_interaction = _p95(interactive_vals)
        print(
            f"\n[T146-{tier}] dom_nodes={dom_nodes} cold={timings_ms['cold_open_rooms']}ms "
            f"interactive_p95={p95_interaction:.1f}ms timings={timings_ms}"
        )

        assert not page_errors, f"页面发生未捕获异常: {page_errors}"
        assert not console_errors, f"浏览器控制台报错: {console_errors}"
        assert not http_errors, f"出现 4xx/5xx/超时响应: {http_errors}"
        assert dom_nodes < 6000, f"DOM 节点膨胀超限: {dom_nodes}"
        cold_budget = 14000.0 if heavy else 8000.0
        assert timings_ms["cold_open_rooms"] < cold_budget, f"首屏冷开超限: {timings_ms['cold_open_rooms']}ms"
        step_budget = 5000.0 if heavy else 3000.0
        for name, val in timings_ms.items():
            if name == "cold_open_rooms":
                continue
            assert val < step_budget, f"交互 {name} 耗时超预算: {val}ms > {step_budget}ms"
    finally:
        store.close()


def test_t146_live_patrol_script_smoke(tmp_path: Path):
    """核验实机拟人只读巡检脚本（scripts/patrol_hot_room_console.py）接口采样、RSS 采集与 JSON 落盘。"""
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    out_json = tmp_path / "patrol_report.json"
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    cfg = ServerConfig(data_dir=data_dir, output_dir=media_dir, instances=[0])
    app = create_app(cfg, runtime=runtime)
    try:
        build_hot_room_dataset(
            store,
            data_dir,
            media_dir,
            message_count=500,
            visitor_count=200,
            pk_battles=2,
            pk_scores_per_battle=20,
            extra_sealed_rooms=1,
        )
        with serve_http(app, lifespan="off") as base_url:
            report, rc = run_patrol(
                base_url=base_url,
                duration_sec=5.0,
                interval_sec=0.1,
                pid=os.getpid(),
                max_p95_ms=5000.0,
                max_rounds=2,
            )
            assert rc == 0, report
            assert report["rounds"] == 2
            assert report["error_count"] == 0
            assert "room_summary" in report["endpoints"]
            assert "room_visitors_weight" in report["endpoints"]
            assert "room_pk" in report["endpoints"]
            assert report["rss"] is not None and report["rss"]["samples"] == 2

            cli_rc = patrol_main([
                "--base-url", base_url,
                "--duration-sec", "5",
                "--interval-sec", "0.1",
                "--max-rounds", "1",
                "--pid", str(os.getpid()),
                "--out-json", str(out_json),
            ])
            assert cli_rc == 0
            saved = json.loads(out_json.read_text(encoding="utf-8"))
            assert saved["rounds"] == 1 and saved["error_count"] == 0
    finally:
        store.close()
