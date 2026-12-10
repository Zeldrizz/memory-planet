"""Run the browser against actual local owners, with session cookies on stdin."""

from __future__ import annotations

import base64
import json
from pathlib import Path
import subprocess
import urllib.parse

from system_scenarios import png_bytes

ROOT = Path(__file__).resolve().parents[2]


def exercise(owner, editor, memory):
    origin = urllib.parse.urlsplit(editor.origin)
    if origin.scheme != "http" or origin.hostname not in ("127.0.0.1", "localhost"):
        raise RuntimeError(
            "browser acceptance requires the disposable loopback fixture"
        )
    cookies = []
    for handler in editor.client.handlers:
        jar = getattr(handler, "cookiejar", None)
        if jar is not None:
            for cookie in jar:
                cookies.append(
                    {
                        "name": cookie.name,
                        "value": cookie.value,
                        "url": editor.origin,
                        "secure": cookie.secure,
                        "httpOnly": cookie.has_nonstandard_attr("HttpOnly"),
                        "sameSite": "Lax",
                    }
                )
    if not cookies:
        raise RuntimeError("the actual editor did not have an issued session cookie")
    fixture = {
        "origin": editor.origin,
        "owner_id": owner.user["id"],
        "memory_id": memory["id"],
        "title": memory["title"],
        "cookies": cookies,
        "image": base64.b64encode(png_bytes()).decode(),
    }
    # Neither a cookie file nor a synthetic authentication endpoint is created.
    # The browser calls the same BFF and object store as the HTTP scenarios.
    result = subprocess.run(
        ["node", str(ROOT / "web/tests/shared-owner-journey.mjs")],
        input=json.dumps(fixture),
        capture_output=True,
        text=True,
        cwd=ROOT,
        timeout=180,
    )
    print(result.stdout, end="", flush=True)
    if result.returncode:
        print(result.stderr[-4500:], flush=True)
        raise RuntimeError("actual shared-owner browser acceptance failed")
