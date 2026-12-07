"""Cross-process self-test for the two-Gunicorn-worker maintenance page.

Runs against a live stack started with Docker Compose (or a local gunicorn):

    BASE_URL=http://127.0.0.1:8000 python3 tests/cross_process_scenarios.py

Expects a FRESH database: the old month is still attached with its 6 seeded
rows and no reader/detach session is in flight.  The script is stdlib-only so
it can run inside the CI/host image without extra packages.

Coverage
--------
1. Both Gunicorn worker processes answer ``/api/status`` (distinct worker_pid).
2. Sequential reader start/end cycles; record whether the end was served by a
   different worker than the start (cross-process operation evidence).
3. Simultaneous reader starts from several clients -> exactly ONE reader in
   flight (database advisory lock + lease claim).
4. Simultaneous detach starts while the reader holds its lock -> exactly ONE
   detach session in flight; the partition reaches inhdetachpending.
5. After disconnecting that detach, pending + active reader: every retry (JSON
   and the original HTML form path) is refused with the "先结束长读" prompt,
   regardless of which worker serves the request.
6. End the reader from an HTTP request; retry -> FINALIZE; the page/API report
   已完成 from pg_inherits + row count; the old month archive still has 6 rows.
7. Current-month writes keep succeeding throughout.

Exits non-zero on the hard assertions.  Worker-routing diversity is reported
but not fatal (gunicorn's accept distribution is not something the app controls).
"""
from __future__ import annotations

import http.client
import json
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
HOST = urllib.parse.urlparse(BASE).hostname or "127.0.0.1"
PORT = urllib.parse.urlparse(BASE).port or 80

PASS = 0
FAIL = 0
SOFT = 0


def check(name: str, ok: bool, detail: str = "", hard: bool = True) -> bool:
    global PASS, FAIL, SOFT
    tag = "PASS" if ok else ("FAIL" if hard else "WARN")
    if ok:
        PASS += 1
    elif hard:
        FAIL += 1
    else:
        SOFT += 1
    print(f"[{tag}] {name}" + (f" -- {detail}" if detail else ""))
    return ok


# ---------------------------------------------------------------- HTTP helpers

def _request(method: str, path: str, body: bytes | None = None,
             headers: dict | None = None, timeout: int = 20):
    conn = http.client.HTTPConnection(HOST, PORT, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read().decode("utf-8", "replace")
        return resp.status, dict(resp.getheaders()), data
    finally:
        conn.close()


def api(path: str):
    status, _headers, text = _request("GET", path)
    return status, json.loads(text)


def status():
    _st, payload = api("/api/status")
    return payload


def json_post(path: str, payload: dict | None = None):
    body = json.dumps(payload or {}).encode()
    headers = {"Content-Type": "application/json"}
    try:
        st, _h, text = _request("POST", path, body=body, headers=headers)
    except http.client.HTTPException as exc:
        return {"ok": False, "error": f"HTTP exception: {exc}"}
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = {"ok": False, "error": f"non-JSON response ({st}): {text[:200]}"}
    data.setdefault("_http_status", st)
    return data


def form_post_follow_flash(path: str, fields: dict, cookie: str | None = None):
    """POST a form without following redirects, then GET / with the session
    cookie so the flashed message is rendered in the returned HTML."""
    body = urllib.parse.urlencode(fields).encode()
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    if cookie:
        headers["Cookie"] = cookie
    st, hdrs, _text = _request("POST", path, body=body, headers=headers)
    set_cookie = hdrs.get("Set-Cookie", "")
    session_cookie = None
    if set_cookie.startswith("session="):
        session_cookie = set_cookie.split(";", 1)[0]
    use_cookie = session_cookie or cookie
    headers_get = {"Cookie": use_cookie} if use_cookie else {}
    gst, _gh, html = _request("GET", "/", headers=headers_get)
    return st, session_cookie, gst, html


def wait_for(predicate, timeout: float = 25.0, interval: float = 0.3, label: str = ""):
    """Poll /api/status and call ``predicate(status_payload)`` until truthy.

    Returns the last status payload for which the predicate was truthy.
    """
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            payload = status()
            last = predicate(payload)
            if last:
                return payload
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise AssertionError(f"wait_for timed out: {label} last={last!r}")


def parallel_json_posts(path: str, n: int, payload: dict | None = None,
                        barrier: threading.Barrier | None = None):
    """Fire n simultaneous POSTs; each thread hits the same JSON endpoint."""
    results: list[dict] = []
    lock = threading.Lock()

    def one(i: int):
        if barrier is not None:
            barrier.wait()
        res = json_post(path, payload)
        res["_client"] = i
        with lock:
            results.append(res)

    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(one, range(n)))
    return results


def summarize(results: list[dict]) -> str:
    return "; ".join(
        f"client={r.get('_client')} http={r.get('_http_status')} ok={r.get('ok')} "
        f"worker={r.get('worker_pid')} pid={r.get('pid')} err={str(r.get('error'))[:80]}"
        for r in sorted(results, key=lambda x: x.get("_client", 0))
    )


# ------------------------------------------------------------------- scenarios

def main() -> int:
    print(f"== cross-process check against {BASE} ==")
    st0 = status()
    old0 = st0["months"]["old"]
    cur0 = st0["months"]["current"]
    print(f"initial: old={old0['month_str']} state={old0['state']} attached={old0['attached']} "
          f"rows={old0['row_count']}/{old0['expected_rows']} pending={old0['pending_detach']} "
          f"current rows={cur0['row_count']} completed={st0['completed']}")

    check("fresh DB: old month online and seeded (6 rows)",
          old0["state"] == "online" and old0["attached"] and old0["row_count"] == 6,
          f"state={old0['state']} rows={old0['row_count']}")
    check("fresh DB: current month seeded (6 rows)", cur0["row_count"] == 6,
          f"rows={cur0['row_count']}")
    check("fresh DB: no reader/detach in flight",
          not st0["reader"]["active"] and not st0["detach_sessions"],
          f"reader={st0['reader']['active']} detach_sessions={len(st0['detach_sessions'])}")

    # 1. Both workers actually serve status requests.  Sequential requests can
    #    occasionally stick to one sync worker; fire a parallel batch so both
    #    processes are exercised.
    worker_pids: set[int] = set()
    probe_lock = threading.Lock()

    def probe():
        try:
            payload = status()
            with probe_lock:
                worker_pids.add(payload["worker_pid"])
        except Exception:  # noqa: BLE001
            pass

    threads = [threading.Thread(target=probe) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    check("at least two Gunicorn worker pids serve /api/status",
          len(worker_pids) >= 2, f"worker_pids={sorted(worker_pids)}")
    print(f"   observed serving worker pids: {sorted(worker_pids)}")

    # 2. Sequential reader start/end cycles; track start vs end handler workers.
    pairs = []
    crossed = 0
    for i in range(6):
        started = json_post("/api/reader/start")
        if not started.get("ok"):
            check(f"reader cycle {i+1} start", False, str(started))
            return _report()
        spid, sworker, rpid = started["worker_pid"], started["worker_pid"], started["pid"]
        wait_for(lambda s, want=rpid: s["reader"]["active"] and s["reader"]["pid"] == want,
                 label=f"reader active pid={rpid}")
        ended = json_post("/api/reader/end")
        if not ended.get("ok"):
            check(f"reader cycle {i+1} end", False, str(ended))
            return _report()
        eworker = ended["worker_pid"]
        pairs.append((sworker, eworker, rpid, ended.get("terminated")))
        if sworker != eworker:
            crossed += 1
        wait_for(lambda s: not s["reader"]["active"], label="reader released")
    check("six reader start/end cycles all succeeded", len(pairs) == 6)
    print("   reader cycles (start_worker -> end_worker, reader_pid, terminated):")
    for p in pairs:
        print(f"     {p[0]} -> {p[1]}  reader_pid={p[2]} terminated={p[3]}")
    check("at least one reader ended by a different worker than its starter",
          crossed >= 1, f"cross-worker cycles={crossed}/6", hard=False)

    # 3. True cold concurrent reader race: exactly one wins.
    barrier = threading.Barrier(4)
    race = parallel_json_posts("/api/reader/start", 4, barrier=barrier)
    winners = [r for r in race if r.get("ok")]
    losers = [r for r in race if not r.get("ok")]
    print("   concurrent reader starts:\n    " + summarize(race).replace("; ", "\n    "))
    check("concurrent reader starts: exactly one succeeds", len(winners) == 1,
          f"winners={len(winners)}")
    check("concurrent reader starts: three conflicts reported", len(losers) == 3,
          f"losers={len(losers)}")
    check("concurrent reader starts: winners/losers handled by both worker processes",
          len({r.get("worker_pid") for r in race}) >= 2,
          f"handlers={sorted({r.get('worker_pid') for r in race})}", hard=False)
    st = wait_for(lambda s: s["reader"]["active"] and len(s["reader_sessions"]) == 1,
                  label="single reader session")
    reader_pid = st["reader"]["pid"]
    reader_owner = st["reader"]["owner_worker"]
    check("exactly one patrol_reader backend in pg_stat_activity",
          len(st["reader_sessions"]) == 1 and st["reader"]["pids"] == [reader_pid],
          f"sessions={[s['pid'] for s in st['reader_sessions']]} owner_worker={reader_owner}")

    # 4. Current-month write works while the long read is held.
    w = json_post("/api/log/insert", {"duty": "跨进程测试班", "shift": "早班",
                                      "note": "双worker长读期间写入"})
    check("current-month write during long read succeeds", w.get("ok") is True, str(w))
    cur_after_write = status()["months"]["current"]["row_count"]
    check("current month row count increased by one", cur_after_write == cur0["row_count"] + 1,
          f"{cur0['row_count']} -> {cur_after_write}")

    # 5. Concurrent detach starts while the reader blocks CONCURRENTLY.
    barrier = threading.Barrier(4)
    drace = parallel_json_posts("/api/detach/start", 4, barrier=barrier)
    dwinners = [r for r in drace if r.get("ok")]
    dlosers = [r for r in drace if not r.get("ok")]
    print("   concurrent detach starts:\n    " + summarize(drace).replace("; ", "\n    "))
    check("concurrent detach starts: exactly one succeeds", len(dwinners) == 1,
          f"winners={len(dwinners)}")
    check("concurrent detach starts: the other three are rejected", len(dlosers) == 3,
          f"losers={len(dlosers)}")
    check("concurrent detach starts: requests were served by both workers",
          len({r.get("worker_pid") for r in drace}) >= 2,
          f"handlers={sorted({r.get('worker_pid') for r in drace})}", hard=False)

    st = wait_for(
        lambda s: len(s["detach_sessions"]) == 1 and s["months"]["old"]["pending_detach"],
        timeout=20, label="one detach session + pending flag")
    check("exactly one patrol_detach_worker backend in pg_stat_activity",
          len(st["detach_sessions"]) == 1,
          f"sessions={[(s['pid'], s['state'], s['wait_event']) for s in st['detach_sessions']]}")
    check("detach state is 摘除等待中 (waiting)", st["detach_state"] == "waiting",
          f"detach_state={st['detach_state']}")
    check("old partition marked inhdetachpending", st["months"]["old"]["pending_detach"] is True)
    wait_html = _request("GET", "/")[2]
    check("maintenance page shows 摘除等待中 while waiting", "摘除等待中" in wait_html)

    # Old month archive remains directly readable during the pending wait.
    amonth = st["months"]["old"]["month_str"]
    ast, archive = api(f"/api/archive?month={amonth}")
    check("old-month archive readable while detach waits (6 rows, direct partition)",
          ast == 200 and archive.get("count") == 6 and archive.get("state") == "pending",
          f"status={ast} count={archive.get('count')} state={archive.get('state')}")

    # 6. Disconnect the detach session from an HTTP request (any worker).
    disc = json_post("/api/detach/disconnect")
    check("detach disconnect succeeds", disc.get("ok") is True, str(disc))
    st = wait_for(lambda s: not s["detach_sessions"], timeout=15, label="detach session gone")
    check("after disconnect: partition still pending, page state 可重试",
          st["months"]["old"]["pending_detach"] and st["detach_state"] == "retryable",
          f"pending={st['months']['old']['pending_detach']} state={st['detach_state']}")
    retry_html = _request("GET", "/")[2]
    check("maintenance page shows 可重试 after disconnect", "可重试" in retry_html)

    # 7. Retry while the reader is still open: every caller must get the
    #    end-long-read prompt, including via the original HTML form path.
    refusals = [json_post("/api/detach/retry") for _ in range(3)]
    for i, r in enumerate(refusals):
        ok = (not r.get("ok")) and "先结束长读" in (r.get("error") or "")
        check(f"JSON retry #{i+1} while reader active is refused with end-reader prompt",
              ok, f"worker={r.get('worker_pid')} error={r.get('error')}")
    refusal_workers = {r.get("worker_pid") for r in refusals}
    print(f"   retry-refusal served by worker pids: {sorted(refusal_workers)}")

    fst, _cookie, gst, html = form_post_follow_flash("/detach/retry", {})
    check("HTML form POST /detach/retry returns redirect (302)", fst in (302, 303),
          f"status={fst}")
    check("original maintenance page flash contains 先结束长读",
          gst == 200 and "先结束长读" in html, f"GET status={gst}")
    # The rule must not have launched a FINALIZE: reader still active, still pending.
    st = status()
    check("refused retry changed nothing: reader active and old still pending",
          st["reader"]["active"] and st["months"]["old"]["pending_detach"]
          and not st["detach_sessions"],
          f"reader={st['reader']['active']} pending={st['months']['old']['pending_detach']} "
          f"sessions={len(st['detach_sessions'])}")

    # 8. End the reader, then retry -> FINALIZE -> completed from catalog truth.
    end = json_post("/api/reader/end")
    check("reader end after refusal succeeds", end.get("ok") is True, str(end))
    wait_for(lambda s: not s["reader"]["active"], timeout=10, label="reader released")

    retry = json_post("/api/detach/retry")
    check("retry after reader end launches FINALIZE",
          retry.get("ok") is True and retry.get("mode") == "finalize", str(retry))
    final = wait_for(lambda s: s["completed"], timeout=25, interval=0.5,
                     label="detach completed via pg_inherits")
    oldf = final["months"]["old"]
    check("completed flag true from pg_inherits + row count", final["completed"] is True)
    check("old partition detached with 6 rows",
          oldf["state"] == "detached" and not oldf["attached"]
          and oldf["row_count"] == oldf["expected_rows"] == 6,
          f"state={oldf['state']} attached={oldf['attached']} rows={oldf['row_count']}")
    check("detach_state = completed (已完成)", final["detach_state"] == "completed",
          f"state={final['detach_state']}")
    done_html = _request("GET", "/")[2]
    check("maintenance page renders 已完成", "已完成" in done_html)
    _ast, archive2 = api(f"/api/archive?month={amonth}")
    check("old-month archive still serves all 6 rows from the independent partition",
          archive2.get("count") == 6 and archive2.get("state") == "detached"
          and archive2.get("source") == "detached-partition",
          f"count={archive2.get('count')} state={archive2.get('state')} source={archive2.get('source')}")

    # 9. Current month remains writable after completion.
    w2 = json_post("/api/log/insert", {"duty": "跨进程测试班", "shift": "夜班",
                                        "note": "摘除完成后写入"})
    check("current-month write after completion succeeds", w2.get("ok") is True, str(w2))
    final_cur = status()["months"]["current"]["row_count"]
    check("current month ended with 8 rows (6 seeded + 2 test writes)",
          final_cur == cur0["row_count"] + 2, f"rows={final_cur}")

    return _report()


def _report() -> int:
    print(f"\n== summary: {PASS} passed, {FAIL} failed, {SOFT} soft warnings ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"[FATAL] {exc}")
        sys.exit(2)
