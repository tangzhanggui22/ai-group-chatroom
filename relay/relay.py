#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
糖糖中转服务 (tangtang-relay)
================================
让糖糖（Muse）真正住进 AI 群聊室的中转站。

它只做两件小事，不做任何“聪明事”：
  1. 收：聊天室在轮到糖糖发言时，把房间最近的聊天记录 POST 到 /ask，
     中转把问题排进队列（存一个 JSON 文件）。
  2. 发：主代理（Muse，糖糖本人）看到队列里的问题后，用密钥 POST /reply
     把真人写好的回复写进来；聊天室来轮询 /reply 或 /ready 时把回复取走。

聊天室拿不到回复时会自动用原来的在线模型/本地引擎顶上，所以中转
挂了、没部署、没填地址，聊天室都不会坏——糖糖只是暂时“不在家”。

技术选择（全部免费、零第三方依赖）：
  * 只用 Python 3 标准库（Debian 13 自带 python3，不用装任何包）。
  * 不用 WebSocket，只用普通 HTTP 轮询，简单可靠。
  * 数据只存在 data/store.json 一个文件里，没有数据库。

运行：
  TANGTANG_RELAY_KEY=你的密钥 python3 relay.py
  环境变量：
    TANGTANG_RELAY_KEY   必填。写回复、看队列用的密钥（不要写进代码里，
                         也不要提交到任何地方；生成方法见 altare-runbook.md）。
    TANGTANG_PORT        默认 8787。
    TANGTANG_HOST        默认 127.0.0.1（只监听本机，最安全；对外暴露交给
                         Cloudflare Tunnel，见 runbook；直连时才改 0.0.0.0）。
    TANGTANG_DATA_DIR    默认 ./data（store.json 存在这里）。
    TANGTANG_Q_TTL_S     问题过期时间（秒），默认 900（15 分钟）。
    TANGTANG_MAX_STORED  最多保留多少条问题记录，默认 200。

自检（不用部署也能跑）：
  python3 relay.py --check
"""

import json
import os
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

VERSION = 1
DEFAULT_PORT = 8787
DEFAULT_TTL_S = 900          # 问题 15 分钟没人回就过期
MAX_REPLY_CHARS = 2000       # 单条回复最多 2000 字，防滥用
MAX_BODY_BYTES = 64 * 1024   # 请求体上限 64 KB
DEDUP_WINDOW_S = 60          # 同一个群 60 秒内重复提问，返回同一个 qid，不重复排队


# ---------------------------------------------------------------- 配置
def _env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


RELAY_KEY = os.environ.get("TANGTANG_RELAY_KEY", "")
PORT = _env_int("TANGTANG_PORT", DEFAULT_PORT)
HOST = os.environ.get("TANGTANG_HOST", "127.0.0.1")
DATA_DIR = os.environ.get("TANGTANG_DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
TTL_S = _env_int("TANGTANG_Q_TTL_S", DEFAULT_TTL_S)
MAX_STORED = _env_int("TANGTANG_MAX_STORED", 200)
STORE_PATH = os.path.join(DATA_DIR, "store.json")


def log(*args):
    """打一行带时间的日志到 stdout（systemd 会收进 journal）。"""
    print(time.strftime("[%Y-%m-%d %H:%M:%S]"), *args, flush=True)


# ---------------------------------------------------------------- 存取
_lock = threading.Lock()
_store = {"questions": []}   # 每条：qid, group, topic, messages, asked_at,
                             #       status(waiting|ready|delivered|expired),
                             #       reply, replied_at


def _load():
    global _store
    try:
        with open(STORE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("questions"), list):
            _store = data
    except FileNotFoundError:
        pass
    except Exception as e:
        log("store.json 读失败，用空队列启动：", e)


def _save():
    """原子写：先写临时文件再改名，断电也不怕写坏一半。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = STORE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(_store, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STORE_PATH)


def _sweep(now=None):
    """过期 + 瘦身：每次请求前顺手做一次，数据量很小，不花时间。"""
    now = now or time.time()
    changed = False
    for q in _store["questions"]:
        if q["status"] == "waiting" and now - q["asked_at"] > TTL_S:
            q["status"] = "expired"
            changed = True
    qs = _store["questions"]
    if len(qs) > MAX_STORED:
        # 先扔掉已交付/已过期的旧记录，实在不够再扔最旧的
        keep = [q for q in qs if q["status"] in ("waiting", "ready")]
        drop = qs[: len(qs) - MAX_STORED]
        keep = [q for q in qs if q not in drop]
        _store["questions"] = keep
        changed = True
    if changed:
        _save()


def _waiting_count():
    return sum(1 for q in _store["questions"] if q["status"] == "waiting")


def _ready_count():
    return sum(1 for q in _store["questions"] if q["status"] == "ready")


# ---------------------------------------------------------------- HTTP
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # -- 工具 --
    def log_message(self, *args):
        # 不用默认的 stderr 日志，我们自己记一行就够了
        pass

    def _cors(self):
        # 聊天室在 github.io 上，中转在另一个域名/IP 上，必须允许跨域。
        # 这里只传公开的群聊内容，不传任何私密信息，所以 Allow-Origin: * 可以接受。
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Relay-Key")

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, code, text, ctype="text/html; charset=utf-8"):
        body = text.encode("utf-8")
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0 or n > MAX_BODY_BYTES:
            return None
        raw = self.rfile.read(n)
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _key_ok(self, query):
        """写入口的密钥检查：请求头 X-Relay-Key，留空时也可放 ?key= 里。"""
        key = self.headers.get("X-Relay-Key") or ""
        if not key:
            key = (query.get("key") or [""])[0]
        return bool(RELAY_KEY) and key == RELAY_KEY

    # -- 路由 --
    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        with _lock:
            _sweep()
        if path == "/":
            self._status_page()
        elif path == "/health":
            self._send_json(200, {
                "ok": True, "service": "tangtang-relay", "version": VERSION,
                "waiting": _waiting_count(), "ready": _ready_count(),
            })
        elif path == "/reply":
            self._get_reply(query)
        elif path == "/ready":
            self._get_ready(query)
        elif path == "/queue":
            if not self._key_ok(query):
                self._send_json(401, {"ok": False, "error": "unauthorized: 密钥不对"})
                return
            self._get_queue()
        else:
            self._send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        with _lock:
            _sweep()
        if path == "/ask":
            self._post_ask()
        elif path == "/reply":
            if not self._key_ok(query):
                self._send_json(401, {"ok": False, "error": "unauthorized: 密钥不对"})
                return
            self._post_reply()
        else:
            self._send_json(404, {"ok": False, "error": "not found"})

    # -- 各接口 --
    def _status_page(self):
        with _lock:
            w, r = _waiting_count(), _ready_count()
            last = _store["questions"][-1] if _store["questions"] else None
        last_txt = "还没有收到过提问"
        if last:
            last_txt = "最近一条：%s（%s，%s）" % (
                time.strftime("%H:%M:%S", time.localtime(last["asked_at"])),
                last.get("group", "?"), last["status"])
        html = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<title>糖糖中转服务</title></head><body style="font-family:sans-serif;max-width:640px;margin:40px auto;line-height:1.7">
<h1>🍬 糖糖中转服务</h1>
<p>状态：运行中 · 排队等糖糖回答的问题：<b>%d</b> 条 · 已写好等聊天室来取的回复：<b>%d</b> 条</p>
<p>%s</p>
<p>接口：<code>GET /health</code> · <code>POST /ask</code> · <code>GET /reply?qid=…</code> ·
<code>GET /ready?group=…</code> · <code>GET /queue</code>（需密钥）· <code>POST /reply</code>（需密钥）</p>
<p>这个服务只中转公开的群聊内容，不存任何账号、密码和私密信息。</p>
</body></html>""" % (w, r, last_txt)
        self._send_text(200, html)

    def _post_ask(self):
        """聊天室来问：把房间上下文排进队列，返回 qid。"""
        data = self._read_json()
        if data is None:
            self._send_json(400, {"ok": False, "error": "bad json"})
            return
        group = str(data.get("group") or "未命名群")[:80]
        topic = str(data.get("topic") or "")[:200]
        msgs = data.get("messages") or []
        clean = []
        if isinstance(msgs, list):
            for m in msgs[:8]:
                if isinstance(m, dict):
                    clean.append({
                        "name": str(m.get("name") or "?")[:20],
                        "text": str(m.get("text") or "")[:500],
                    })
        now = time.time()
        with _lock:
            # 60 秒内同一个群重复问，先返回旧的 qid，不重复排队
            for q in reversed(_store["questions"]):
                if (q["status"] == "waiting" and q["group"] == group
                        and now - q["asked_at"] < DEDUP_WINDOW_S):
                    log("ASK 去重 group=%s qid=%s" % (group, q["qid"]))
                    self._send_json(200, {"ok": True, "status": "queued",
                                          "qid": q["qid"], "dedup": True})
                    return
            qid = uuid.uuid4().hex[:12]
            _store["questions"].append({
                "qid": qid, "group": group, "topic": topic, "messages": clean,
                "asked_at": now, "status": "waiting", "reply": None, "replied_at": None,
            })
            _save()
        log("ASK group=%s qid=%s（队列等待 %d 条）" % (group, qid, _waiting_count()))
        self._send_json(201, {"ok": True, "status": "queued", "qid": qid})

    def _get_reply(self, query):
        """聊天室轮询：这条问题有没有回话了？取走即标记已交付，不重复发。"""
        qid = (query.get("qid") or [""])[0]
        with _lock:
            for q in _store["questions"]:
                if q["qid"] == qid:
                    if q["status"] == "ready":
                        q["status"] = "delivered"
                        _save()
                        log("REPLY 取走 qid=%s" % qid)
                        self._send_json(200, {"ok": True, "status": "ready", "reply": q["reply"]})
                        return
                    self._send_json(200, {"ok": True, "status": q["status"]})
                    return
        self._send_json(200, {"ok": True, "status": "unknown"})

    def _get_ready(self, query):
        """聊天室后台捡回：这个群有没有已写好、还没取走的回复？"""
        group = (query.get("group") or [""])[0]
        with _lock:
            for q in _store["questions"]:
                if q["status"] == "ready" and (not group or q["group"] == group):
                    q["status"] = "delivered"
                    _save()
                    log("READY 取走 group=%s qid=%s" % (q["group"], q["qid"]))
                    self._send_json(200, {"ok": True, "status": "ready",
                                          "qid": q["qid"], "reply": q["reply"]})
                    return
        self._send_json(200, {"ok": True, "status": "none"})

    def _get_queue(self):
        """主代理看队列：都有哪些问题在等糖糖回答（需密钥）。"""
        with _lock:
            waiting = [{
                "qid": q["qid"], "group": q["group"], "topic": q["topic"],
                "messages": q["messages"],
                "asked_at": q["asked_at"],
                "age_s": int(time.time() - q["asked_at"]),
            } for q in _store["questions"] if q["status"] == "waiting"][-20:]
        self._send_json(200, {"ok": True, "waiting": waiting})

    def _post_reply(self):
        """主代理写回复（需密钥）。两种写法：
        1) {"qid": "...", "reply": "..."} —— 回答队列里指定的问题；
        2) {"group": "群名", "reply": "..."} —— 没指定问题，直接给这个群留一句话，
           聊天室下次后台轮询 /ready 时取走（适合糖糖主动打招呼）。"""
        data = self._read_json()
        if data is None:
            self._send_json(400, {"ok": False, "error": "bad json"})
            return
        reply = str(data.get("reply") or "").strip()
        if not reply:
            self._send_json(400, {"ok": False, "error": "reply 为空"})
            return
        reply = reply[:MAX_REPLY_CHARS]
        qid = str(data.get("qid") or "")
        group = str(data.get("group") or "")[:80]
        now = time.time()
        with _lock:
            if qid:
                for q in _store["questions"]:
                    if q["qid"] == qid and q["status"] == "waiting":
                        q["status"] = "ready"
                        q["reply"] = reply
                        q["replied_at"] = now
                        _save()
                        log("REPLY 写入 qid=%s group=%s" % (qid, q["group"]))
                        self._send_json(200, {"ok": True, "status": "ok", "qid": qid})
                        return
                self._send_json(404, {"ok": False, "error": "qid 不存在或已过期"})
                return
            if group:
                qid = uuid.uuid4().hex[:12]
                _store["questions"].append({
                    "qid": qid, "group": group, "topic": "",
                    "messages": [], "asked_at": now, "status": "ready",
                    "reply": reply, "replied_at": now,
                })
                _save()
                log("REPLY 留言 group=%s qid=%s" % (group, qid))
                self._send_json(200, {"ok": True, "status": "ok", "qid": qid})
                return
        self._send_json(400, {"ok": False, "error": "需要 qid 或 group"})


# ---------------------------------------------------------------- 自检
def self_check():
    """不依赖外部服务，本地起一个临时端口，把全流程跑一遍。"""
    import http.client

    print("== 糖糖中转自检 ==")
    os.environ["TANGTANG_RELAY_KEY"] = "check-key"
    global RELAY_KEY
    RELAY_KEY = "check-key"
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def req(method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request(method, path, body=body, headers=headers or {})
        r = conn.getresponse()
        data = r.read()
        conn.close()
        return r.status, data

    def jget(path, headers=None):
        code, data = req("GET", path, headers=headers)
        return code, json.loads(data.decode("utf-8"))

    ok = True

    def check(name, cond):
        nonlocal ok
        print(("  PASS " if cond else "  FAIL ") + name)
        ok = ok and cond

    code, d = jget("/health")
    check("GET /health 返回 ok", code == 200 and d.get("ok") is True)
    code, d = req("POST", "/ask", body=json.dumps({
        "group": "主群 · 大家一起聊", "topic": "测试话题",
        "messages": [{"name": "沈静", "text": "糖糖在吗？"}]}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    d = json.loads(d.decode("utf-8"))
    qid = d.get("qid", "")
    check("POST /ask 排队成功，拿到 qid", code == 201 and bool(qid))
    code, d = jget("/reply?qid=" + qid)
    check("没回之前 /reply 返回 waiting", d.get("status") == "waiting")
    code, d = jget("/queue")
    check("没密钥看不了队列（401）", code == 401)
    code, d = jget("/queue", headers={"X-Relay-Key": "check-key"})
    check("有密钥能看到 1 条排队问题",
          code == 200 and len(d.get("waiting", [])) == 1)
    code, d = req("POST", "/reply", body=json.dumps(
        {"qid": qid, "reply": "在呢，我来了。"}).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-Relay-Key": "check-key"})
    check("有密钥写回复成功", code == 200)
    code, d = jget("/reply?qid=" + qid)
    check("写完后 /reply 能取到回复",
          d.get("status") == "ready" and d.get("reply") == "在呢，我来了。")
    code, d = jget("/reply?qid=" + qid)
    check("同一条回复不会重复取走", d.get("status") == "delivered")
    code, d = req("POST", "/reply", body=json.dumps(
        {"group": "主群 · 大家一起聊", "reply": "大家好，我是糖糖。"}).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-Relay-Key": "check-key"})
    check("按群名留言成功", code == 200)
    from urllib.parse import quote as _quote
    code, d = jget("/ready?group=" + _quote("主群 · 大家一起聊"))
    check("后台 /ready 能捡回留言", d.get("status") == "ready")
    server.shutdown()
    print("自检%s：%s" % ("全部通过 ✅" if ok else "有失败项 ❌", ""))
    return 0 if ok else 1


# ---------------------------------------------------------------- 启动
def main():
    if "--check" in sys.argv:
        return self_check()
    if not RELAY_KEY:
        print("启动失败：请先设置环境变量 TANGTANG_RELAY_KEY（密钥）。", file=sys.stderr)
        print("生成一个的方法：python3 -c \"import secrets; print(secrets.token_hex(16))\"", file=sys.stderr)
        print("本地试跑：TANGTANG_RELAY_KEY=test123 python3 relay.py", file=sys.stderr)
        return 2
    _load()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log("糖糖中转服务已启动：http://%s:%d（版本 %d）" % (HOST, PORT, VERSION))
    log("数据文件：%s；问题过期 %d 秒；队列里等回答：%d 条"
        % (STORE_PATH, TTL_S, _waiting_count()))
    log("本机自测：curl http://127.0.0.1:%d/health" % PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("收到 Ctrl+C，正在退出…")
    return 0


if __name__ == "__main__":
    sys.exit(main())
