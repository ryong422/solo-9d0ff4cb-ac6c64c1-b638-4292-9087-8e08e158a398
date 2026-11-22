#!/usr/bin/env python3
"""多批并发 + 统一巡检 + 慢扫描的端到端实测。仅依赖标准库。

用法：
  # 常规实例（JOB_SCAN_INTERVAL 默认 0.2）
  python3 tests/e2e_multi.py --base http://127.0.0.1:8000
  # 慢扫描实例（例如 JOB_SCAN_DELAY=2.5），会额外跑慢扫描用例
  python3 tests/e2e_multi.py --base http://127.0.0.1:8000 --slow-base http://127.0.0.1:8200
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request

FAILURES = []


def api(base, method, path, payload=None, timeout=10):
    data = headers = None
    if payload is not None:
        data = json.dumps(payload).encode()
        headers = {"Content-Type": "application/json"}
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def text(base, path):
    req = urllib.request.Request(base + path)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.read().decode()


def check(name, cond, detail=""):
    print("[%s] %s%s" % ("PASS" if cond else "FAIL", name,
                         (" | " + detail) if detail else ""))
    if not cond:
        FAILURES.append(name)


def wait_for(base, jid, pred, timeout_s, interval=0.1):
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        st, body = api(base, "GET", "/api/jobs/" + jid)
        assert st == 200, body
        last = body
        if pred(body):
            return body
        time.sleep(interval)
    return last


def inspector(base):
    st, body = api(base, "GET", "/api/inspector")
    assert st == 200, body
    return body


def test_f_scan_counts(base):
    """页面刷新不扫 /proc；扫描轮数只随巡检周期增长，不随作业数增长。"""
    print("== F. 扫描次数：页面刷新与多批并发 ==")
    html = text(base, "/")
    check("F1 页面标记待更新", "待更新" in html and "processes_pending" in html)

    # 先空转 2 轮，等巡检进入稳定节奏
    time.sleep(0.5)
    i0 = inspector(base)
    # 并发起 4 批（时限 8s，窗口内跑不完，收尾靠超时强杀，不留停止态进程）
    jobs = []
    for k in range(4):
        st, j = api(base, "POST", "/api/jobs",
                    {"limit": 8, "total": 300, "workers": 2, "delay": 0.3})
        assert st == 201, j
        jobs.append(j)
    check("F2 新批次刚创建时进程清单待更新",
          all(j["processes_pending"] and j["processes"] == [] for j in jobs),
          "pending=%s" % [j["processes_pending"] for j in jobs])

    t0 = time.time()
    reqs = 0
    paused_jobs = jobs[:2]
    paused = []
    while time.time() - t0 < 4.0:
        st, lst = api(base, "GET", "/api/jobs")
        assert st == 200, lst
        reqs += 1
        for j in jobs:
            st, _ = api(base, "GET", "/api/jobs/" + j["id"])
            assert st == 200
            reqs += 1
        # 对前两批各做一次暂停（只做一次）
        if not paused and time.time() - t0 > 1.0:
            for j in paused_jobs:
                st, pj = api(base, "POST", "/api/jobs/%s/pause" % j["id"])
                paused.append((j["id"], st, pj))
        time.sleep(0.05)

    i1 = inspector(base)
    window = time.time() - t0
    completed = i1["scan_completed"] - i0["scan_completed"]
    traversals = i1["proc_traversals"] - i0["proc_traversals"]
    calls = i1["scan_calls"] - i0["scan_calls"]
    expected = window / i1["scan_interval"]
    # 每轮恰好遍历一次 /proc。测量时可能撞上进行中的一轮（已遍历、未发布），
    # 因此允许 1 次在途；扫描次数由巡检周期决定，与请求数、批次数无关。
    inflight = calls - completed
    check("F3 页面刷新不触发 /proc 扫描",
          calls - traversals in (0, 1) and inflight in (0, 1)
          and calls <= round(expected) + 3,
          "%d 次 API 请求 / %.1fs 内：scan_completed=%d traversals=%d scan_calls=%d（理论≈%.0f）"
          % (reqs, window, completed, traversals, calls, expected))
    check("F4 每轮巡检最多遍历一次 /proc",
          calls - traversals in (0, 1) and inflight in (0, 1),
          "completed=%d traversals=%d calls=%d（在途 %d 轮）"
          % (completed, traversals, calls, inflight))
    check("F5 扫描次数不随批次数放大",
          calls <= round(expected) + 3,
          "4 批同时跑，%.1fs 内共 %d 次遍历" % (window, calls))

    # 暂停确认必须使用操作之后开始的采样
    ok = True
    detail = []
    for jid, st, pj in paused:
        if st != 200:
            ok = False
            detail.append("%s pause=%s" % (jid, st))
            continue
        paused_body = wait_for(base, jid, lambda b: b["state"] == "PAUSED", 10)
        if paused_body["state"] != "PAUSED":
            ok = False
            detail.append("%s 未进入 PAUSED" % jid)
            continue
        if not (paused_body["processes_sample_seq"] >= pj["processes_required_seq"]
                and paused_body["processes_sampled_at"] >= j["created_at"]):
            ok = False
        if not all(p["state"] in ("T", "t") for p in paused_body["processes"]):
            ok = False
        detail.append("%s seq=%s/%s 停住=%s" % (
            jid, paused_body["processes_sample_seq"],
            paused_body["processes_required_seq"],
            [p["state"] for p in paused_body["processes"]]))
    check("F6 暂停由操作之后开始的采样确认", ok, "；".join(detail))

    # 续跑：受理后立即可用，且清单先标待更新，再等新采样
    ok = True
    detail = []
    for jid, _, _ in paused:
        st, rj = api(base, "POST", "/api/jobs/%s/resume" % jid)
        if st != 200 or rj["state"] != "RUNNING" or not rj["processes_pending"] \
                or rj["processes"] != []:
            ok = False
            detail.append("%s resume=%s pending=%s processes=%s"
                          % (jid, st, rj.get("processes_pending"), rj.get("processes")))
            continue
        run = wait_for(base, jid, lambda b: not b["processes_pending"], 5)
        if run["processes_pending"] or run["processes_sample_seq"] < rj["processes_required_seq"]:
            ok = False
        detail.append("%s seq=%s/%s" % (jid, run["processes_sample_seq"],
                                        rj["processes_required_seq"]))
    check("F7 续跑后先标待更新，再由新采样刷新", ok, "；".join(detail))

    # 其余批次靠时限收尾：确认并发下仍按原规则超时，且终态清空进程清单
    end_ids = [j["id"] for j in jobs]
    finals = [wait_for(base, jid, lambda b: b["ended"], 15) for jid in end_ids]
    check("F8 并发多批按原时限收尾",
          all(f["state"] == "TIMEOUT" for f in finals),
          "states=%s" % [f["state"] for f in finals])
    check("F9 终态作业不再展示进程且清单不待更新",
          all(f["processes"] == [] and not f["processes_pending"] for f in finals))
    # 另起一批小作业，确认并发环境里能自然跑完
    small = []
    for _ in range(3):
        st, j = api(base, "POST", "/api/jobs",
                    {"limit": 30, "total": 3, "workers": 1, "delay": 0.2})
        assert st == 201, j
        small.append(j["id"])
    done = [wait_for(base, jid, lambda b: b["ended"], 20) for jid in small]
    check("F10 并发环境小批次自然完成",
          all(f["state"] == "COMPLETED" and f["done"] == f["total"] for f in done),
          "states=%s" % [(f["state"], f["done"]) for f in done])
    return jobs


def test_g_slow(base):
    """慢扫描（每轮 2.5s）期间：启动/暂停/续跑照常，超时不受影响，终态不被迟到采样改写。"""
    print("== G. 慢扫描：控制可用、确认等有效采样、超时不被拖慢 ==")
    info = inspector(base)
    check("G0 慢扫描实例", info["scan_delay"] >= 1.0,
          "scan_delay=%.2fs interval=%.2fs" % (info["scan_delay"], info["scan_interval"]))

    # --- 启动后在拿到有效采样前，清单待更新 ---
    st, j = api(base, "POST", "/api/jobs",
                {"limit": 20, "total": 400, "workers": 2, "delay": 0.3})
    jid = j["id"]
    t_start = time.time()
    check("G1 启动后立即可用且清单待更新",
          st == 201 and j["state"] == "RUNNING" and j["processes_pending"]
          and j["processes"] == [],
          "pending=%s processes=%s" % (j["processes_pending"], j["processes"]))
    first = wait_for(base, jid, lambda b: not b["processes_pending"],
                     2 * info["scan_delay"] + 3)
    got = time.time() - t_start
    check("G2 慢扫描下有效采样耗时在一个扫描周期量级",
          not first["processes_pending"] and got >= info["scan_delay"] * 0.8,
          "%.2fs（一轮 %.2fs，最坏等两轮）" % (got, info["scan_delay"]))

    # --- 暂停受理不受慢扫描阻塞；已暂停要等操作之后的采样 ---
    t_req = time.time()
    st, pj = api(base, "POST", "/api/jobs/%s/pause" % jid, timeout=5)
    pause_latency = time.time() - t_req
    check("G3 慢扫描期间暂停受理不被阻塞",
          st == 200 and pj["state"] == "PAUSING" and pause_latency < info["scan_delay"] / 2,
          "受理耗时 %.3fs，scan_delay=%.2fs" % (pause_latency, info["scan_delay"]))
    check("G4 受理暂停后清单先标待更新",
          pj["processes_pending"] and pj["processes"] == []
          and pj["processes_last_count"] >= 1,
          "pending=%s last_count=%s" % (pj["processes_pending"], pj["processes_last_count"]))

    paused = wait_for(base, jid, lambda b: b["state"] == "PAUSED", 20)
    t_paused = time.time()
    used_seq = paused["processes_sample_seq"]
    req_seq = pj["processes_required_seq"]
    check("G5 已暂停由暂停之后开始的采样确认",
          paused["state"] == "PAUSED" and used_seq >= req_seq,
          "确认用时 %.2fs，采样 #%d（要求 ≥#%d）" % (t_paused - t_req, used_seq, req_seq))
    check("G6 确认时组内进程均为停止态",
          len(paused["processes"]) > 0
          and all(p["state"] in ("T", "t") for p in paused["processes"]),
          "procs=%s" % paused["processes"])

    # 快照不扫 /proc：慢扫描期间刷新详情也必须很快
    t_get = time.time()
    for _ in range(20):
        api(base, "GET", "/api/jobs/" + jid)
    get_cost = time.time() - t_get
    check("G7 慢扫描期间网页刷新不被拖住", get_cost < info["scan_delay"] / 2,
          "20 次详情刷新 %.3fs" % get_cost)

    # --- 续跑：受理快，清单先待更新，再用新采样 ---
    t_res = time.time()
    st, rj = api(base, "POST", "/api/jobs/%s/resume" % jid, timeout=5)
    res_latency = time.time() - t_res
    check("G8 慢扫描期间续跑受理不被阻塞",
          st == 200 and rj["state"] == "RUNNING" and res_latency < info["scan_delay"] / 2
          and rj["processes_pending"],
          "受理耗时 %.3fs" % res_latency)
    run = wait_for(base, jid,
                   lambda b: b["ended"]
                   or (not b["processes_pending"]
                       and b["processes_sample_seq"] >= rj["processes_required_seq"]),
                   4 * info["scan_delay"] + 8)
    check("G9 续跑后用续跑之后开始的采样刷新清单",
          run["ended"] or (not run["processes_pending"]
                            and run["processes_sample_seq"] >= rj["processes_required_seq"]),
          "state=%s 采样 #%d（要求 ≥#%d）" % (run["state"], run["processes_sample_seq"],
                                              rj["processes_required_seq"]))
    final = wait_for(base, jid, lambda b: b["ended"], 40)
    check("G10 慢扫描下按原时限超时", final["state"] == "TIMEOUT",
          "state=%s done=%s" % (final["state"], final["done"]))

    # --- 运行中到点强杀：巡检再慢也不能拖住超时 ---
    st, cj = api(base, "POST", "/api/jobs",
                 {"limit": 3, "total": 300, "workers": 2, "delay": 0.3})
    cid = cj["id"]
    t0 = time.time()
    cf = wait_for(base, cid, lambda b: b["ended"], 12)
    dt = time.time() - t0
    check("G11 慢扫描运行中仍准时超时",
          cf["state"] == "TIMEOUT" and abs(dt - 3) < 1.2, "%.2fs" % dt)
    check("G12 慢扫描超时后进程组清空", len(cf["processes"]) == 0)

    # --- 暂停确认期间到点：仍按超时处理，不被慢扫描拖住 ---
    st, pj = api(base, "POST", "/api/jobs",
                 {"limit": 2, "total": 300, "workers": 2, "delay": 0.3})
    pid = pj["id"]
    time.sleep(0.2)
    t0 = time.time()
    st, req = api(base, "POST", "/api/jobs/%s/pause" % pid, timeout=5)
    pf = wait_for(base, pid, lambda b: b["ended"], 12)
    dt = time.time() - t0
    check("G13 慢扫描确认暂停期间到点仍按超时",
          st == 200 and req["state"] == "PAUSING"
          and pf["state"] == "TIMEOUT" and abs(dt - 2) < 1.2,
          "pause=%s final=%s %.2fs" % (st, pf["state"], dt))

    # --- 终态一旦确定，迟到的采样不得改写 ---
    snap0 = api(base, "GET", "/api/jobs/" + cid)[1]
    # 等至少 2 轮慢扫描完成
    s0 = inspector(base)["scan_rounds"]
    while inspector(base)["scan_rounds"] - s0 < 2:
        time.sleep(0.2)
    snap1 = api(base, "GET", "/api/jobs/" + cid)[1]
    check("G14 迟到采样不改写终态",
          snap1["state"] == snap0["state"] == "TIMEOUT"
          and snap1["ended_at"] == snap0["ended_at"]
          and snap1["processes"] == [] and snap1["done"] == snap0["done"],
          "state=%s ended_at=%s" % (snap1["state"], snap1["ended_at"]))
    st1, _ = api(base, "POST", "/api/jobs/%s/pause" % cid)
    st2, _ = api(base, "POST", "/api/jobs/%s/resume" % cid)
    snap2 = api(base, "GET", "/api/jobs/" + cid)[1]
    check("G15 终态拒绝迟到的暂停/继续且结果不变",
          st1 == 409 and st2 == 409 and snap2["state"] == "TIMEOUT"
          and snap2["ended_at"] == snap0["ended_at"],
          "pause=%s resume=%s" % (st1, st2))
    return jid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--slow-base", default=None,
                        help="慢扫描实例（JOB_SCAN_DELAY>0）的地址，省略则跳过 G 组")
    args = parser.parse_args()
    base = args.base.rstrip("/")

    test_f_scan_counts(base)
    if args.slow_base:
        test_g_slow(args.slow_base.rstrip("/"))
    else:
        print("== G. 慢扫描用例已跳过（未提供 --slow-base）==")

    print("=" * 50)
    if FAILURES:
        print("失败 %d 项：%s" % (len(FAILURES), ", ".join(FAILURES)))
        return 1
    print("全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
