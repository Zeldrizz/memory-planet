"""Bounded HTTP clients and a loopback SMTP inbox for real-process checks."""

from __future__ import annotations

import email
import email.policy
import http.cookiejar
import json
import queue
import socketserver
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Callable, TypeVar

T = TypeVar("T")
MAX_BODY = 8 << 20


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self):
        return json.loads(self.body)


class Browser:
    """Use the public BFF session/CSRF protocol; never mint a test delegation."""

    def __init__(self, origin: str):
        self.origin = origin
        self.csrf = ""
        self.user: dict = {}
        self.client = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
        )

    def request(
        self, method: str, path: str, body=None, *, headers=None, expected=(200,)
    ) -> Response:
        outgoing = {"Accept": "application/json", **(headers or {})}
        if method not in ("GET", "HEAD"):
            outgoing["Origin"] = self.origin
            outgoing["X-CSRF-Token"] = self.csrf
            outgoing.setdefault("Idempotency-Key", str(uuid.uuid4()))
        if body is not None:
            outgoing["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.origin + path,
            data=None if body is None else json.dumps(body).encode(),
            headers=outgoing,
            method=method,
        )
        try:
            response = self.client.open(request, timeout=15)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            raw = response.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                raise RuntimeError("public fixture response exceeded its byte budget")
            result = Response(
                response.status,
                {key.lower(): value for key, value in response.headers.items()},
                raw,
            )
        if result.status not in expected:
            try:
                reason = result.json().get("code", "invalid_response")
            except (ValueError, AttributeError):
                reason = "invalid_response"
            # Neither cookies nor request/response bodies enter the transcript.
            raise RuntimeError(
                f"{method} {urllib.parse.urlsplit(path).path}: HTTP {result.status}, {reason}"
            )
        return result

    def login(self, email_address: str, password: str) -> None:
        result = self.request(
            "POST", "/api/v1/auth/login", {"email": email_address, "password": password}
        ).json()
        self.csrf, self.user = result["csrf_token"], result["user"]
        if not self.csrf or not self.user.get("id"):
            raise RuntimeError("public login did not establish a session")


def eventually(label: str, action: Callable[[], T], *, timeout=60, interval=0.25) -> T:
    deadline = time.monotonic() + timeout
    while True:
        result = action()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise RuntimeError(f"deadline waiting for {label}")
        time.sleep(interval)


class SMTPInbox:
    """Receive actual SMTP locally. No outbound mail or application auth mocks."""

    def __init__(self):
        self.messages: queue.Queue[bytes] = queue.Queue(maxsize=32)
        messages = self.messages

        class Receiver(socketserver.StreamRequestHandler):
            def handle(self):
                self.connection.settimeout(10)
                self.wfile.write(b"220 local.memoryplanet.test ESMTP\r\n")
                data = None
                size = 0
                while True:
                    line = self.rfile.readline(8193)
                    if not line or len(line) > 8192:
                        return
                    if data is not None:
                        if line == b".\r\n":
                            try:
                                messages.put_nowait(b"".join(data))
                            except queue.Full:
                                self.wfile.write(b"452 inbox full\r\n")
                            else:
                                self.wfile.write(b"250 accepted\r\n")
                            data = None
                        else:
                            size += len(line)
                            if size > 1 << 20:
                                return
                            data.append(line[1:] if line.startswith(b"..") else line)
                        continue
                    command = line.split(b" ", 1)[0].strip().upper()
                    if command in (b"EHLO", b"HELO"):
                        self.wfile.write(
                            b"250-local.memoryplanet.test\r\n250 SIZE 1048576\r\n"
                        )
                    elif command == b"DATA":
                        data, size = [], 0
                        self.wfile.write(b"354 send message\r\n")
                    elif command == b"QUIT":
                        self.wfile.write(b"221 closing\r\n")
                        return
                    elif command in (b"MAIL", b"RCPT", b"RSET", b"NOOP"):
                        self.wfile.write(b"250 OK\r\n")
                    else:
                        self.wfile.write(b"500 unsupported command\r\n")

        class LocalServer(socketserver.ThreadingTCPServer):
            daemon_threads = True
            allow_reuse_address = False

        self.server = LocalServer(("127.0.0.1", 0), Receiver)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.address = "127.0.0.1:" + str(self.server.server_address[1])

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def verification_token(self, recipient: str) -> str:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            try:
                raw = self.messages.get(timeout=max(0.1, deadline - time.monotonic()))
            except queue.Empty:
                break
            message = email.message_from_bytes(raw, policy=email.policy.default)
            if recipient not in str(message["To"]):
                continue
            part = (
                message.get_body(preferencelist=("plain", "html"))
                if message.is_multipart()
                else message
            )
            text = part.get_content()
            for word in text.split():
                parsed = urllib.parse.urlsplit(word.strip("<>\"'"))
                token = urllib.parse.parse_qs(parsed.fragment).get("token", [])
                if token:
                    return token[0]
        raise RuntimeError("actual verification email was not received")
