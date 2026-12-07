"""End-to-end HTTP scenario against a running page (BASE_URL env or :8000).

Expects a fresh database (old month still attached, 6 rows each).
Drives: long read -> detach wait -> disconnect -> retry refused -> end read -> FINALIZE.
"""
import json, time, urllib.request, urllib.parse, http.cookiejar
import os
BASE=os.environ.get("BASE_URL","http://127.0.0.1:8000")
cj=http.cookiejar.CookieJar()
op=urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
def get(path):
    r=op.open(BASE+path, timeout=10); return r.status, r.read().decode()
def api(path): return json.loads(get(path)[1])
def post(path, data=None):
    body=urllib.parse.urlencode(data or {}).encode()
    r=op.open(urllib.request.Request(BASE+path, data=body, method="POST"), timeout=20)
    return r.status, r.read().decode()
def show(tag):
    s=api("/api/status")
    old=s["months"]["old"]; cur=s["months"]["current"]
    print(f"[{tag}] old state={old['state']} pending={old['pending_detach']} rows={old['row_count']} | "
          f"current rows={cur['row_count']} | reader={bool(s['reader']['active'])}/{s['reader']['pid']} | "
          f"detach thread={s['detach']['thread_alive']} result={s['detach']['result']} err={s['detach']['error']} | "
          f"sessions={[(x['pid'],x['state'],x['wait_event']) for x in s['detach_sessions']]} | completed={s['completed']}")
    return s

print("== 1. initial"); show("init")
st,body=get("/archive?month=2026-11"); print("archive 200, has 甲班:", "甲班" in body)

print("== 2. start long read")
post("/reader/start"); time.sleep(0.5); s=show("reader-on")
# current month query + write through HTTP
print("current api:", api("/api/current")["count"]); post("/log/insert", {"duty":"测试班","shift":"早班","note":"长读期间写入"}); show("after-write")

print("== 3. start detach concurrently (must wait on reader)")
post("/detach/start"); time.sleep(2.0); show("detach-waiting")
st,body=get("/archive?month=2026-11"); print("archive during wait:", st, "甲班 present:", "甲班" in body)
print("archive api count:", api("/api/archive?month=2026-11")["count"], "source:", api("/api/archive?month=2026-11")["source"])
post("/log/insert", {"duty":"测试班","shift":"中班","note":"摘除等待期间写入"}); show("write-during-wait")

print("== 4. disconnect detach session")
post("/detach/disconnect"); time.sleep(1); s=show("after-disconnect")
print("archive after abort:", api("/api/archive?month=2026-11")["count"], api("/api/archive?month=2026-11")["state"])

print("== 5. retry while long read still active (should be refused, page not completed)")
post("/detach/retry"); time.sleep(0.5); show("retry-refused")

print("== 6. end long read, then retry finalize")
post("/reader/end"); time.sleep(0.5); show("reader-off")
post("/detach/retry"); time.sleep(3); s=show("finalize-done")
print("archive after done:", api("/api/archive?month=2026-11")["count"], api("/api/archive?month=2026-11")["state"], api("/api/archive?month=2026-11")["source"])
print("current after done:", api("/api/current")["count"])
st,body=get("/"); print("index completed tag:", "已完成" in body)
