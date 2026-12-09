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

运行方式：
  1) 独立服务器：TANGTANG_RELAY_KEY=你的密钥 python3 relay.py
  2) PythonAnywhere 免费版：WSGI 入口见同目录 wsgi.py（application），
     在网站设置里把密钥等环境变量填好即可；行为和独立服务器完全一致。
  环境变量：
    TANGTANG_RELAY_KEY   必填。写回复、看队列用的密钥（不要写进代码里，
                         也不要提交到任何地方；生成方法见 altare-runbook.md）。
    TANGTANG_PORT        默认 8787（只对独立服务器有效）。
    TANGTANG_HOST        默认 127.0.0.1（只对独立服务器有效）。
    TANGTANG_DATA_DIR    默认 ./data（store.json 存在这里）。
    TANGTANG_Q_TTL_S     问题过期时间（秒），默认 900（15 分钟）。
    TANGTANG_MAX_STORED  最多保留多少条问题记录，默认 200。
    TANGTANG_ROOMS       会议室房间表，格式 "房间id=进房码,房间id2=进房码2"。
                         不设 = 会议室功能关闭（/room/* 全部返回 503）。
                         会议室：POST /room/join 拿令牌 → POST /room/post 发言
                         → GET /room/poll 轮询新消息。真人和外部 AI agent
                         都走这三个口子，居民 AI 不参与。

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

VERSION = 3
DEFAULT_PORT = 8787
DEFAULT_TTL_S = 900          # 问题 15 分钟没人回就过期
MAX_REPLY_CHARS = 2000       # 单条回复最多 2000 字，防滥用
MAX_BODY_BYTES = 64 * 1024   # 请求体上限 64 KB（/room/upload 例外，见下面）
DEDUP_WINDOW_S = 60          # 同一个群 60 秒内重复提问，返回同一个 qid，不重复排队
MAX_ROOM_MSGS = 500          # 每个会议室最多保留最近 500 条消息
MAX_ROOM_TEXT = 2000         # 会议室单条消息最多 2000 字
MAX_ROOM_NAME = 30           # 会议室显示名最多 30 字
MAX_FILE_BYTES = 60 * 1024 * 1024        # 会议室单文件上限 60 MB
MAX_ROOM_FILES_BYTES = 300 * 1024 * 1024  # 每间房文件总量上限 300 MB（PA 免费盘小）
ROOM_FILE_TTL_S = 48 * 3600    # 会议室文件保留 48 小时，过期自动清
FILES_DIR = os.environ.get("TANGTANG_FILES_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "room_files"))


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
_store = {"questions": [], "rooms": {}}
# questions 每条：qid, group, topic, messages, asked_at,
#       status(waiting|ready|delivered|expired), reply, replied_at
# rooms 每间：{"members": {token: {"name","kind","joined_at"}},
#             "messages": [{"seq","name","kind","text","ts"}], "next_seq": int}


def _load():
    global _store
    try:
        with open(STORE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("questions"), list):
            _store = data
            if not isinstance(_store.get("rooms"), dict):
                _store["rooms"] = {}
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


# ---------------------------------------------------------------- 纯逻辑分发（与 HTTP 框架无关）
# handle_request() 是唯一真正处理请求的函数：stdlib 的 Handler 和
# PythonAnywhere 的 WSGI 入口都调它，所以两种部署的行为完全一致。
# 参数：method（大写）、path（/ask 这种）、query（parse_qs 的结果）、
#       headers（键全小写）、body（请求体 bytes，None 表示非法/超大）。
# 返回：(http_status, content_type, body_bytes)。
def _json_bytes(obj):
    return json.dumps(obj, ensure_ascii=False).encode("utf-8")


def _json_resp(code, obj):
    return code, "application/json; charset=utf-8", _json_bytes(obj)


def _key_ok(headers, query):
    """写入口的密钥检查：请求头 X-Relay-Key，留空时也可放 ?key= 里。"""
    key = headers.get("x-relay-key") or ""
    if not key:
        key = (query.get("key") or [""])[0]
    return bool(RELAY_KEY) and key == RELAY_KEY


def _parse_body(body):
    if body is None or len(body) == 0 or len(body) > MAX_BODY_BYTES:
        return None
    try:
        data = json.loads(body.decode("utf-8"))
    except Exception:
        return None
    return data if isinstance(data, dict) else None


def _status_html():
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
<p>会议室：<code>POST /room/join</code> · <code>POST /room/post</code> · <code>GET /room/poll</code>（进房码在服务器环境变量里配）</p>
<p>这个服务只中转公开的群聊内容，不存任何账号、密码和私密信息。</p>
</body></html>""" % (w, r, last_txt)
    return 200, "text/html; charset=utf-8", html.encode("utf-8")


def _do_ask(body):
    """聊天室来问：把房间上下文排进队列，返回 qid。"""
    data = _parse_body(body)
    if data is None:
        return _json_resp(400, {"ok": False, "error": "bad json"})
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
                return _json_resp(200, {"ok": True, "status": "queued",
                                        "qid": q["qid"], "dedup": True})
        qid = uuid.uuid4().hex[:12]
        _store["questions"].append({
            "qid": qid, "group": group, "topic": topic, "messages": clean,
            "asked_at": now, "status": "waiting", "reply": None, "replied_at": None,
        })
        _save()
    log("ASK group=%s qid=%s（队列等待 %d 条）" % (group, qid, _waiting_count()))
    return _json_resp(201, {"ok": True, "status": "queued", "qid": qid})


def _do_get_reply(query):
    """聊天室轮询：这条问题有没有回话了？取走即标记已交付，不重复发。"""
    qid = (query.get("qid") or [""])[0]
    with _lock:
        for q in _store["questions"]:
            if q["qid"] == qid:
                if q["status"] == "ready":
                    q["status"] = "delivered"
                    _save()
                    log("REPLY 取走 qid=%s" % qid)
                    return _json_resp(200, {"ok": True, "status": "ready", "reply": q["reply"]})
                return _json_resp(200, {"ok": True, "status": q["status"]})
    return _json_resp(200, {"ok": True, "status": "unknown"})


def _do_get_ready(query):
    """聊天室后台捡回：这个群有没有已写好、还没取走的回复？"""
    group = (query.get("group") or [""])[0]
    with _lock:
        for q in _store["questions"]:
            if q["status"] == "ready" and (not group or q["group"] == group):
                q["status"] = "delivered"
                _save()
                log("READY 取走 group=%s qid=%s" % (q["group"], q["qid"]))
                return _json_resp(200, {"ok": True, "status": "ready",
                                        "qid": q["qid"], "reply": q["reply"]})
    return _json_resp(200, {"ok": True, "status": "none"})


def _do_get_queue():
    """主代理看队列：都有哪些问题在等糖糖回答（需密钥）。"""
    with _lock:
        waiting = [{
            "qid": q["qid"], "group": q["group"], "topic": q["topic"],
            "messages": q["messages"],
            "asked_at": q["asked_at"],
            "age_s": int(time.time() - q["asked_at"]),
        } for q in _store["questions"] if q["status"] == "waiting"][-20:]
    return _json_resp(200, {"ok": True, "waiting": waiting})


def _do_post_reply(body):
    """主代理写回复（需密钥）。两种写法：
    1) {"qid": "...", "reply": "..."} —— 回答队列里指定的问题；
    2) {"group": "群名", "reply": "..."} —— 没指定问题，直接给这个群留一句话，
       聊天室下次后台轮询 /ready 时取走（适合糖糖主动打招呼）。"""
    data = _parse_body(body)
    if data is None:
        return _json_resp(400, {"ok": False, "error": "bad json"})
    reply = str(data.get("reply") or "").strip()
    if not reply:
        return _json_resp(400, {"ok": False, "error": "reply 为空"})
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
                    return _json_resp(200, {"ok": True, "status": "ok", "qid": qid})
            return _json_resp(404, {"ok": False, "error": "qid 不存在或已过期"})
        if group:
            qid = uuid.uuid4().hex[:12]
            _store["questions"].append({
                "qid": qid, "group": group, "topic": "",
                "messages": [], "asked_at": now, "status": "ready",
                "reply": reply, "replied_at": now,
            })
            _save()
            log("REPLY 留言 group=%s qid=%s" % (group, qid))
            return _json_resp(200, {"ok": True, "status": "ok", "qid": qid})
    return _json_resp(400, {"ok": False, "error": "需要 qid 或 group"})


# ---------------------------------------------------------------- 会议室
# 真人开链接进来、外部 AI agent 拿邀请卡进来，共用一间"会议室"。
# 居民 AI 不参与。进房靠进房码（环境变量 TANGTANG_ROOMS 配置），
# 进房后发一个参与者令牌（token），发言/轮询都带令牌，不再用码。
import hmac as _hmac


def _room_codes():
    """解析 TANGTANG_ROOMS："房间id=进房码,房间id2=进房码2"。每次调用都读
    环境变量，方便自检和热改。没配 = 会议室功能关闭。"""
    raw = os.environ.get("TANGTANG_ROOMS", "") or ""
    out = {}
    for part in raw.split(","):
        part = part.strip()
        if "=" in part:
            rid, code = part.split("=", 1)
            rid, code = rid.strip(), code.strip()
            if rid and code:
                out[rid] = code
    return out


def _room_get(room_id, create=False):
    rooms = _store.setdefault("rooms", {})
    room = rooms.get(room_id)
    if room is None and create:
        room = {"members": {}, "messages": [], "next_seq": 1}
        rooms[room_id] = room
    return room


def _room_member(room, token):
    if not room or not token:
        return None
    return room.get("members", {}).get(token)


def _do_room_join(body):
    """进房：{room, code, name, kind} → {ok, token, room, name, kind, latest}"""
    data = _parse_body(body)
    if data is None:
        return _json_resp(400, {"ok": False, "error": "bad json"})
    codes = _room_codes()
    if not codes:
        return _json_resp(503, {"ok": False, "error": "rooms not configured"})
    room_id = str(data.get("room") or "").strip()
    code = str(data.get("code") or "")
    if room_id not in codes:
        return _json_resp(404, {"ok": False, "error": "room not found"})
    if not _hmac.compare_digest(code, codes[room_id]):
        return _json_resp(403, {"ok": False, "error": "wrong code"})
    name = str(data.get("name") or "").strip()[:MAX_ROOM_NAME]
    if not name:
        return _json_resp(400, {"ok": False, "error": "name 为空"})
    kind = str(data.get("kind") or "human")
    if kind not in ("human", "agent"):
        kind = "human"
    token = uuid.uuid4().hex
    with _lock:
        room = _room_get(room_id, create=True)
        room["members"][token] = {"name": name, "kind": kind,
                                  "joined_at": time.time()}
        _save()
        latest = room["next_seq"] - 1
    log("ROOM JOIN room=%s name=%s kind=%s" % (room_id, name, kind))
    return _json_resp(200, {"ok": True, "token": token, "room": room_id,
                            "name": name, "kind": kind, "latest": latest})


def _do_room_post(body):
    """发言：{room, token, text} → {ok, seq}"""
    data = _parse_body(body)
    if data is None:
        return _json_resp(400, {"ok": False, "error": "bad json"})
    room_id = str(data.get("room") or "").strip()
    token = str(data.get("token") or "")
    text = str(data.get("text") or "").strip()
    if not text:
        return _json_resp(400, {"ok": False, "error": "text 为空"})
    text = text[:MAX_ROOM_TEXT]
    with _lock:
        room = _room_get(room_id)
        member = _room_member(room, token)
        if member is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        seq = room["next_seq"]
        room["next_seq"] = seq + 1
        room["messages"].append({
            "seq": seq, "name": member["name"], "kind": member["kind"],
            "text": text, "ts": time.time(),
        })
        if len(room["messages"]) > MAX_ROOM_MSGS:
            room["messages"] = room["messages"][-MAX_ROOM_MSGS:]
        _save()
    log("ROOM POST room=%s name=%s seq=%d" % (room_id, member["name"], seq))
    return _json_resp(200, {"ok": True, "seq": seq})


def _do_room_poll(query):
    """轮询：?room=..&token=..&since=<seq> → since 之后的消息 + 在场名单。
    不带 since 时返回最近 50 条。"""
    room_id = (query.get("room") or [""])[0]
    token = (query.get("token") or [""])[0]
    since_raw = (query.get("since") or [""])[0]
    try:
        since = int(since_raw) if since_raw != "" else None
    except ValueError:
        since = None
    with _lock:
        room = _room_get(room_id)
        member = _room_member(room, token)
        if member is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        msgs = room["messages"]
        if since is None:
            out = msgs[-50:]
        else:
            out = [m for m in msgs if m["seq"] > since]
        members = [{"name": m["name"], "kind": m["kind"]}
                   for m in room["members"].values()]
        latest = room["next_seq"] - 1
    return _json_resp(200, {"ok": True, "room": room_id, "messages": out,
                            "latest": latest, "members": members})


# ---------------------------------------------------------------- 会议室文件
# 成员把片段/图片传上来（POST /room/upload，原始字节作请求体，文件名走
# 查询参数 name），总编 GET /room/download 取走、POST /room/delete 清掉。
# 文件只落盘，元信息（id/原名/大小/上传者/时间）记在 room["files"] 里；
# 48 小时自动过期，每间房总量上限 300 MB（PythonAnywhere 免费盘小）。

_FILE_CTYPES = {
    ".mp4": "video/mp4", ".mov": "video/quicktime", ".webm": "video/webm",
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".webp": "image/webp", ".gif": "image/gif",
    ".mp3": "audio/mpeg", ".wav": "audio/wav", ".m4a": "audio/mp4",
    ".zip": "application/zip", ".md": "text/plain; charset=utf-8",
    ".txt": "text/plain; charset=utf-8", ".json": "application/json",
    ".pdf": "application/pdf",
}


def _files_dir(room_id):
    d = os.path.join(FILES_DIR, room_id)
    os.makedirs(d, exist_ok=True)
    return d


def _file_path(room_id, meta):
    return os.path.join(_files_dir(room_id),
                        meta["id"] + "__" + meta["name"])


def _file_sweep(room_id, room):
    """删掉过期文件（磁盘 + 元信息）。调用方需持锁。返回是否有变化。"""
    now = time.time()
    keep, changed = [], False
    for meta in room.get("files", []):
        if now - meta.get("ts", 0) > ROOM_FILE_TTL_S:
            try:
                os.remove(_file_path(room_id, meta))
            except OSError:
                pass
            changed = True
        else:
            keep.append(meta)
    if changed:
        room["files"] = keep
    return changed


def _room_auth(query):
    """文件接口共用的令牌校验：返回 (room_id, room, member) 或 None。"""
    room_id = (query.get("room") or [""])[0]
    token = (query.get("token") or [""])[0]
    room = _room_get(room_id)
    member = _room_member(room, token)
    if member is None:
        return None
    return room_id, room, member


def _do_room_upload(query, body):
    """上传：POST /room/upload?room=..&token=..&name=<文件名>，请求体=文件原始字节
    → {ok, file_id, name, size}"""
    if body is None or len(body) == 0:
        return _json_resp(400, {"ok": False, "error": "文件为空"})
    if len(body) > MAX_FILE_BYTES:
        return _json_resp(413, {"ok": False, "error": "文件超过 60 MB 上限"})
    raw_name = (query.get("name") or ["file"])[0]
    name = os.path.basename(raw_name.replace("\\", "/")).strip()
    name = "".join(c for c in name if c not in '<>:"|?*')[:80] or "file"
    with _lock:
        auth = _room_auth(query)
        if auth is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        room_id, room, member = auth
        room.setdefault("files", [])
        if _file_sweep(room_id, room):
            _save()
        total = sum(f.get("size", 0) for f in room["files"])
        if total + len(body) > MAX_ROOM_FILES_BYTES:
            return _json_resp(413, {"ok": False,
                                    "error": "房间文件总量已满（300 MB），等总编取走清理后再传"})
        meta = {"id": uuid.uuid4().hex[:12], "name": name,
                "size": len(body), "by": member["name"], "ts": time.time()}
        with open(_file_path(room_id, meta), "wb") as f:
            f.write(body)
        room["files"].append(meta)
        _save()
    log("ROOM UPLOAD room=%s by=%s name=%s size=%d"
        % (room_id, member["name"], name, len(body)))
    return _json_resp(200, {"ok": True, "file_id": meta["id"],
                            "name": name, "size": len(body)})


def _do_room_files(query):
    """列表：GET /room/files?room=..&token=.. → {ok, files:[{file_id,name,size,by,ts}]}"""
    with _lock:
        auth = _room_auth(query)
        if auth is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        room_id, room, member = auth
        room.setdefault("files", [])
        if _file_sweep(room_id, room):
            _save()
        out = [{"file_id": f["id"], "name": f["name"], "size": f["size"],
                "by": f["by"], "ts": f["ts"]} for f in room["files"]]
    return _json_resp(200, {"ok": True, "room": room_id, "files": out})


def _do_room_download(query):
    """下载：GET /room/download?room=..&token=..&file=<file_id> → 文件原始字节"""
    file_id = (query.get("file") or [""])[0]
    with _lock:
        auth = _room_auth(query)
        if auth is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        room_id, room, member = auth
        meta = None
        for f in room.get("files", []):
            if f["id"] == file_id:
                meta = f
                break
        if meta is None:
            return _json_resp(404, {"ok": False, "error": "file not found"})
        path = _file_path(room_id, meta)
        try:
            with open(path, "rb") as fh:
                data = fh.read()
        except OSError:
            return _json_resp(404, {"ok": False, "error": "file gone"})
    ext = os.path.splitext(meta["name"])[1].lower()
    ctype = _FILE_CTYPES.get(ext, "application/octet-stream")
    log("ROOM DOWNLOAD room=%s by=%s name=%s size=%d"
        % (room_id, member["name"], meta["name"], len(data)))
    return 200, ctype, data


def _do_room_delete(body):
    """删除：{room, token, file} → {ok}（总编取走后清掉，腾地方）"""
    data = _parse_body(body)
    if data is None:
        return _json_resp(400, {"ok": False, "error": "bad json"})
    room_id = str(data.get("room") or "").strip()
    token = str(data.get("token") or "")
    file_id = str(data.get("file") or "")
    with _lock:
        room = _room_get(room_id)
        member = _room_member(room, token)
        if member is None:
            return _json_resp(401, {"ok": False, "error": "bad token"})
        room.setdefault("files", [])
        before = len(room["files"])
        keep = []
        for f in room["files"]:
            if f["id"] == file_id:
                try:
                    os.remove(_file_path(room_id, f))
                except OSError:
                    pass
            else:
                keep.append(f)
        room["files"] = keep
        _save()
    if len(keep) == before:
        return _json_resp(404, {"ok": False, "error": "file not found"})
    log("ROOM DELETE room=%s by=%s file=%s" % (room_id, member["name"], file_id))
    return _json_resp(200, {"ok": True})


def handle_request(method, path, query, headers, body):
    """框架无关的请求分发。method 大写；query 是 parse_qs 的结果；
    headers 的键全小写；body 是 bytes 或 None。返回 (status, ctype, body)。"""
    path = (path or "/").rstrip("/") or "/"
    with _lock:
        _sweep()
    if method == "OPTIONS":
        return 204, "application/json; charset=utf-8", b""
    if method == "GET" and path == "/":
        return _status_html()
    if method == "GET" and path == "/health":
        return _json_resp(200, {
            "ok": True, "service": "tangtang-relay", "version": VERSION,
            "waiting": _waiting_count(), "ready": _ready_count(),
            "rooms": sorted(_room_codes().keys()),
        })
    if method == "GET" and path == "/reply":
        return _do_get_reply(query)
    if method == "GET" and path == "/ready":
        return _do_get_ready(query)
    if method == "GET" and path == "/queue":
        if not _key_ok(headers, query):
            return _json_resp(401, {"ok": False, "error": "unauthorized: 密钥不对"})
        return _do_get_queue()
    if method == "POST" and path == "/ask":
        return _do_ask(body)
    if method == "POST" and path == "/reply":
        if not _key_ok(headers, query):
            return _json_resp(401, {"ok": False, "error": "unauthorized: 密钥不对"})
        return _do_post_reply(body)
    if method == "POST" and path == "/room/join":
        return _do_room_join(body)
    if method == "POST" and path == "/room/post":
        return _do_room_post(body)
    if method == "GET" and path == "/room/poll":
        return _do_room_poll(query)
    if method == "POST" and path == "/room/upload":
        return _do_room_upload(query, body)
    if method == "GET" and path == "/room/files":
        return _do_room_files(query)
    if method == "GET" and path == "/room/download":
        return _do_room_download(query)
    if method == "POST" and path == "/room/delete":
        return _do_room_delete(body)
    return _json_resp(404, {"ok": False, "error": "not found"})


# ---------------------------------------------------------------- stdlib HTTP 入口（独立服务器用）
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        # 不用默认的 stderr 日志，我们自己记一行就够了
        pass

    def _cors(self):
        # 聊天室在 github.io 上，中转在另一个域名/IP 上，必须允许跨域。
        # 这里只传公开的群聊内容，不传任何私密信息，所以 Allow-Origin: * 可以接受。
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Relay-Key")

    def _dispatch(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        headers = {k.lower(): v for k, v in self.headers.items()}
        body = b""
        if self.command == "POST":
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                n = 0
            limit = MAX_FILE_BYTES if parsed.path == "/room/upload" else MAX_BODY_BYTES
            if 0 < n <= limit:
                body = self.rfile.read(n)
            elif n > limit:
                body = None  # 超大请求体：不读，直接判非法
        status, ctype, payload = handle_request(
            self.command, parsed.path, query, headers, body)
        self.send_response(status)
        self._cors()
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def do_OPTIONS(self):
        self._dispatch()

    def do_GET(self):
        self._dispatch()

    def do_POST(self):
        self._dispatch()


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

    # ---- 会议室 ----
    os.environ["TANGTANG_ROOMS"] = "fengzhi-baijia=testcode8"
    code, d = req("POST", "/room/join", body=json.dumps(
        {"room": "fengzhi-baijia", "code": "wrong", "name": "甲",
         "kind": "human"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    check("会议室：进房码错了进不去（403）", code == 403)
    code, d = req("POST", "/room/join", body=json.dumps(
        {"room": "fengzhi-baijia", "code": "testcode8", "name": "小真人",
         "kind": "human"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    d = json.loads(d.decode("utf-8"))
    tok_h = d.get("token", "")
    check("会议室：真人拿码进房，拿到令牌", code == 200 and bool(tok_h))
    code, d = req("POST", "/room/join", body=json.dumps(
        {"room": "fengzhi-baijia", "code": "testcode8", "name": "客座Muse",
         "kind": "agent"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    d = json.loads(d.decode("utf-8"))
    tok_a = d.get("token", "")
    check("会议室：agent 进房，拿到令牌", code == 200 and bool(tok_a))
    code, d = req("POST", "/room/post", body=json.dumps(
        {"room": "fengzhi-baijia", "token": tok_h,
         "text": "大家好，今天讨论 EP2。"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    d = json.loads(d.decode("utf-8"))
    seq1 = d.get("seq", 0)
    check("会议室：真人发言成功", code == 200 and seq1 >= 1)
    code, d = req("POST", "/room/post", body=json.dumps(
        {"room": "fengzhi-baijia", "token": tok_a,
         "text": "收到，我有个想法。"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    check("会议室：agent 发言成功", code == 200)
    code, d = req("POST", "/room/post", body=json.dumps(
        {"room": "fengzhi-baijia", "token": "假令牌",
         "text": "混进来"}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    check("会议室：假令牌发言被拒（401）", code == 401)
    code, d = jget("/room/poll?room=fengzhi-baijia&token=" + tok_a +
                   "&since=" + str(seq1))
    check("会议室：poll 只拿到 since 之后的消息",
          code == 200 and len(d.get("messages", [])) == 1
          and d["messages"][0]["name"] == "客座Muse")
    code, d = jget("/room/poll?room=fengzhi-baijia&token=" + tok_h)
    check("会议室：不带 since 能看到最近消息和在场名单",
          code == 200 and len(d.get("messages", [])) == 2
          and len(d.get("members", [])) == 2)

    # ---- 会议室文件 ----
    payload = b"\x00\x01\x02fake-mp4-bytes" * 10
    code, d = req("POST", "/room/upload?room=fengzhi-baijia&token=" + tok_a +
                  "&name=seg2-noodle.mp4", body=payload,
                  headers={"Content-Type": "application/octet-stream"})
    d = json.loads(d.decode("utf-8"))
    fid = d.get("file_id", "")
    check("会议室文件：成员上传成功，拿到 file_id", code == 200 and bool(fid))
    code, d = req("POST", "/room/upload?room=fengzhi-baijia&token=bad&name=x.mp4",
                  body=payload, headers={"Content-Type": "application/octet-stream"})
    check("会议室文件：假令牌上传被拒（401）", code == 401)
    code, d = jget("/room/files?room=fengzhi-baijia&token=" + tok_h)
    check("会议室文件：列表能看到刚传的文件",
          code == 200 and len(d.get("files", [])) == 1
          and d["files"][0]["name"] == "seg2-noodle.mp4")
    code, data = req("GET", "/room/download?room=fengzhi-baijia&token=" +
                     tok_h + "&file=" + fid)
    check("会议室文件：下载字节与上传一致", code == 200 and data == payload)
    code, d = req("POST", "/room/delete", body=json.dumps(
        {"room": "fengzhi-baijia", "token": tok_h, "file": fid}).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    check("会议室文件：删除成功", code == 200)
    code, d = jget("/room/files?room=fengzhi-baijia&token=" + tok_h)
    check("会议室文件：删后列表为空", code == 200 and d.get("files") == [])
    os.environ.pop("TANGTANG_ROOMS", None)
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
