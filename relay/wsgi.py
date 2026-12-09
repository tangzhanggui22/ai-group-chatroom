#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WSGI 入口（PythonAnywhere 免费版用）。

把 relay.py 的纯逻辑 handle_request() 包成 WSGI application，
行为和 `python3 relay.py` 独立服务器完全一致。

PythonAnywhere 设置：
  * 网站的 WSGI 配置文件指向这个文件；
  * 环境变量在网站设置里填：TANGTANG_RELAY_KEY（必填）、
    TANGTANG_DATA_DIR（可选，默认是本目录下的 data/）；
  * 代码从 GitHub 仓库拉：tangzhanggui22/ai-group-chatroom 的 relay/ 目录，
    本文件就放在 relay.py 旁边。
"""
import os
import sys
from urllib.parse import parse_qs

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import relay  # noqa: E402

# WSGI 进程启动时把磁盘上的队列读进来（独立服务器是在 main() 里读的）。
relay._load()

_STATUS_TEXT = {
    200: "200 OK",
    201: "201 Created",
    204: "204 No Content",
    400: "400 Bad Request",
    401: "401 Unauthorized",
    403: "403 Forbidden",
    404: "404 Not Found",
    413: "413 Payload Too Large",
    503: "503 Service Unavailable",
}


def application(environ, start_response):
    method = (environ.get("REQUEST_METHOD") or "GET").upper()
    path = environ.get("PATH_INFO") or "/"
    query = parse_qs(environ.get("QUERY_STRING") or "")
    headers = {}
    for key, value in environ.items():
        if key.startswith("HTTP_"):
            headers[key[5:].replace("_", "-").lower()] = value
    if environ.get("CONTENT_TYPE"):
        headers["content-type"] = environ["CONTENT_TYPE"]
    try:
        length = int(environ.get("CONTENT_LENGTH") or 0)
    except ValueError:
        length = 0
    if length > 0:
        body = environ["wsgi.input"].read(length)
    else:
        body = b""

    status, ctype, payload = relay.handle_request(method, path, query, headers, body)
    start_response(_STATUS_TEXT.get(status, "%d OK" % status), [
        ("Content-Type", ctype),
        ("Content-Length", str(len(payload))),
        ("Access-Control-Allow-Origin", "*"),
        ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
        ("Access-Control-Allow-Headers", "Content-Type, X-Relay-Key"),
    ])
    return [payload]
