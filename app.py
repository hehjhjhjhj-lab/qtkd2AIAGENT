#!/usr/bin/env python3
"""Vercel / WSGI entrypoint.

Wraps the stdlib `AgentHandler` (server_agent_nhom7.py) into a standard WSGI callable named `app`,
so Vercel's Python runtime (and gunicorn / waitress / wsgiref locally) can serve the whole site:
    - Vercel  : pyproject.toml -> [project.scripts] app = "app:app"
    - Local   : python app.py   (serves on http://127.0.0.1:8090)
"""
from __future__ import annotations

import io
import sys
from email.message import Message
from http import HTTPStatus
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server_agent_nhom7 import AgentHandler  # noqa: E402

_HOP_BY_HOP = {"connection", "keep-alive", "transfer-encoding", "upgrade", "proxy-connection", "te", "trailers"}


def _build_headers(environ: dict) -> Message:
    hdrs = Message()
    for key, val in environ.items():
        if key.startswith("HTTP_"):
            name = key[5:].replace("_", "-").title()
            hdrs[name] = str(val)
    if environ.get("CONTENT_TYPE"):
        hdrs["Content-Type"] = environ["CONTENT_TYPE"]
    if environ.get("CONTENT_LENGTH"):
        hdrs["Content-Length"] = environ["CONTENT_LENGTH"]
    return hdrs


def app(environ, start_response):
    method = (environ.get("REQUEST_METHOD") or "GET").upper()
    path = environ.get("PATH_INFO") or "/"
    qs = environ.get("QUERY_STRING") or ""
    full_path = path + (("?" + qs) if qs else "")

    try:
        length = int(environ.get("CONTENT_LENGTH") or 0)
    except ValueError:
        length = 0
    body = environ["wsgi.input"].read(length) if length > 0 else b""

    captured: dict = {"status": 200, "headers": []}

    class _H(AgentHandler):
        def __init__(self) -> None:  # noqa: D401 - bypass socket-based BaseHTTPRequestHandler init
            self.command = method
            self.path = full_path
            self.request_version = "HTTP/1.1"
            self.headers = _build_headers(environ)
            self.rfile = io.BytesIO(body)
            self.wfile = io.BytesIO()

        def send_response(self, code, message=None):  # type: ignore[override]
            captured["status"] = int(code)

        def send_header(self, keyword, value):  # type: ignore[override]
            captured["headers"].append((str(keyword), str(value)))

        def end_headers(self):  # type: ignore[override]
            return None

    handler_obj = _H()
    fn = getattr(handler_obj, "do_" + method, None)
    if fn is None:
        payload = b'{"error":"Method Not Allowed"}'
        start_response("405 Method Not Allowed", [("Content-Type", "application/json"), ("Content-Length", str(len(payload)))])
        return [payload]

    try:
        fn()
    except Exception as exc:  # last-resort guard so the function never crashes
        payload = ('{"error":"Lỗi xử lý hệ thống: %s"}' % str(exc).replace('"', "'")).encode("utf-8")
        start_response("500 Internal Server Error", [("Content-Type", "application/json; charset=utf-8"), ("Content-Length", str(len(payload)))])
        return [payload]

    out = handler_obj.wfile.getvalue()
    code = captured["status"]
    try:
        phrase = HTTPStatus(code).phrase
    except ValueError:
        phrase = "OK"
    headers = [(k, v) for k, v in captured["headers"] if k.lower() not in _HOP_BY_HOP]
    if not any(k.lower() == "content-length" for k, _ in headers):
        headers.append(("Content-Length", str(len(out))))
    start_response(f"{code} {phrase}", headers)
    return [out]


# Alias for platforms that look for `application`
application = app


if __name__ == "__main__":
    from wsgiref.simple_server import make_server

    port = 8090
    print(f"Serving on http://127.0.0.1:{port}")
    make_server("127.0.0.1", port, app).serve_forever()
