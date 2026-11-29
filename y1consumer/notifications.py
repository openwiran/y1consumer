"""Notification server: receives RAI_Notify requests from the Near-RT RIC.

The producer sends ``POST {notificationTargetAddress}`` with a ``RaiNotification`` JSON body and expects
``204 No Content``. Over TLS the producer must present a client certificate issued by the trusted CA
(mutual TLS), so that nobody else can inject notifications.

A ``RaiNotification`` either carries reports or announces that the subscription has ended::

    {"subscriptionId": "...", "raiReports": [ {RaiReport}, ... ]}
    {"subscriptionId": "...", "terminationIndication": true, "terminationCause": "UNKNOWN" | "OVERLOAD"}
"""

from __future__ import annotations

import json
import logging
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Optional

log = logging.getLogger("y1consumer")

MAX_BODY = 4 * 1024 * 1024

NotificationHandler = Callable[[dict], None]


def validate_notification(obj: object) -> dict:
    """Minimal structural check of a ``RaiNotification``. Raises ``ValueError``."""
    if not isinstance(obj, dict):
        raise ValueError("a JSON object is expected")
    if not isinstance(obj.get("subscriptionId"), str):
        raise ValueError("subscriptionId is missing")
    if obj.get("terminationIndication") is True:
        return obj
    reports = obj.get("raiReports")
    if not isinstance(reports, list) or not reports:
        raise ValueError("raiReports shall be present when terminationIndication is not true")
    return obj


class NotificationServer:
    """HTTP(S) server that calls ``handler(notification)`` for every valid ``RaiNotification``
    POSTed to ``path`` and answers ``204``. If the handler raises, the producer gets ``500``.

    With ``cert``/``key`` the server uses TLS; with ``ca`` it also requires a client certificate
    signed by that CA (mutual TLS)."""

    def __init__(self, handler: NotificationHandler, host: str = "127.0.0.1", port: int = 9443,
                 path: str = "/y1/notifications", *, cert: Optional[str] = None,
                 key: Optional[str] = None, ca: Optional[str] = None):
        self.path = path
        self.handler = handler
        self.httpd = ThreadingHTTPServer((host, port), self._request_handler())
        self.httpd.daemon_threads = True
        self.tls = bool(cert)
        if cert:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_cert_chain(cert, key)
            if ca:
                ctx.load_verify_locations(ca)
                ctx.verify_mode = ssl.CERT_REQUIRED
            # the handshake then runs in the per-connection thread, not in the accept loop
            self.httpd.socket = ctx.wrap_socket(self.httpd.socket, server_side=True,
                                                do_handshake_on_connect=False)
        self.port = self.httpd.server_address[1]
        self._thread = threading.Thread(target=self.httpd.serve_forever, name="y1-notifications", daemon=True)

    def url(self, host: Optional[str] = None) -> str:
        """A ``notificationTargetAddress`` pointing at this server."""
        h = host or self.httpd.server_address[0]
        if h in ("0.0.0.0", "127.0.0.1", "::"):
            h = "localhost"   # matches the subject alternative names of the development certificates
        return f"{'https' if self.tls else 'http'}://{h}:{self.port}{self.path}"

    def start(self) -> "NotificationServer":
        self._thread.start()
        return self

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def _request_handler(self):
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"          # keep-alive: the producer reuses its connection
            server_version = "y1consumer"

            def log_message(self, fmt, *args):
                log.debug("%s " + fmt, self.client_address[0], *args)

            def _reply(self, status: int, detail: str = "", cause: str = "") -> None:
                body = b""
                if status >= 400:   # errors are ProblemDetails objects (3GPP TS 29.122 clause 5.2.6)
                    problem = {"status": status, "detail": detail, **({"cause": cause} if cause else {})}
                    body = json.dumps(problem).encode()
                self.send_response(status)
                if body:
                    self.send_header("Content-Type", "application/problem+json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = self.headers.get("Content-Length")
                if length is None:
                    return self._reply(411, "Content-Length required")
                if int(length) > MAX_BODY:
                    self.close_connection = True
                    return self._reply(413, "notification too large")
                data = self.rfile.read(int(length))
                if self.path.split("?", 1)[0] != server.path:
                    return self._reply(404, "unknown notification URI")
                if self.headers.get_content_type() != "application/json":
                    return self._reply(415, "application/json expected")
                try:
                    notification = validate_notification(json.loads(data))
                except ValueError as exc:
                    return self._reply(400, f"invalid RaiNotification: {exc}", "INVALID_MSG_FORMAT")
                try:
                    server.handler(notification)
                except Exception as exc:
                    log.exception("notification handler failed")
                    return self._reply(500, str(exc))
                self._reply(204)

            def do_GET(self):
                self.close_connection = True       # any request body is left unread
                self.send_response(405)
                self.send_header("Allow", "POST")
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_PUT = do_DELETE = do_GET

        return Handler
