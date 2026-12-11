#!/usr/bin/env python3
"""Measure a fresh and a partly warmed NGINX cache backed by local Garage."""

from __future__ import annotations

import gzip
import json
import os
import re
import secrets
import socketserver
import subprocess
import tempfile
import threading
import time
from contextlib import ExitStack
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

from check import published_port, start_container
from object_store import LABEL, command, start_object_store
from pki import private_write

NGINX = "nginx:1.30.9-alpine@sha256:f4d899d80aace5e118306956588eb256be0a1bcac97058d98e4788cd1c9082d5"
TILE_TYPE = "application/vnd.mapbox-vector-tile"
CACHE_CONTROL = "public, max-age=86400, immutable"
# Empty MVT layer with extent 4096 and version 2.
TILE = gzip.compress(b"\x1a\x0e\x0a\x07fixture\x28\x80\x20\x78\x02", mtime=0)
HTTP = build_opener(ProxyHandler({}))


def curl_config(path, access, secret):
    private_write(path, "user = " + json.dumps(access + ":" + secret) + "\n")
    return path


def s3(store, credentials, key, *, upload=None, headers=()):
    args = [
        "curl", "--disable", "--silent", "--noproxy", "*", "--max-time", "2",
        "--include", "--aws-sigv4", "aws:amz:" + store["region"] + ":s3",
        "--config", str(credentials), "--url", store["endpoint"] + "/" + store["bucket"] + key,
    ]
    if upload is not None:
        args += ["--request", "PUT", "--data-binary", "@-"]
    for header in headers:
        args += ["--header", header]
    result = subprocess.run(args, input=upload, capture_output=True, timeout=3, check=False)
    if result.returncode:
        raise RuntimeError("local signed S3 request failed")
    head, separator, body = result.stdout.partition(b"\r\n\r\n")
    status, _, fields = head.partition(b"\r\n")
    if not separator or not status.startswith(b"HTTP/"):
        raise RuntimeError("invalid response from local Garage")
    return int(status.split()[1]), BytesParser().parsebytes(fields), body


def reader_and_private_bucket(store, directory):
    token = store["bucket"].removeprefix("fixture-")
    container = "mp-object-store-" + token
    state = json.loads(command("docker", "inspect", container))[0]
    if state["Config"]["Labels"].get(LABEL) != token:
        raise RuntimeError("refusing to alter Garage outside this fixture")

    def garage(*args):
        return command("docker", "exec", container, "/garage", *args)

    created = garage("key", "create", "fixture-cdn-reader")
    access = re.search(r"^Key ID:\s+(\S+)$", created, re.MULTILINE)
    secret = re.search(r"^Secret key:\s+(\S+)$", created, re.MULTILINE)
    if not access or not secret:
        raise RuntimeError("Garage did not create the fixture's reader credentials")
    garage("bucket", "allow", "--read", store["bucket"], "--key", "fixture-cdn-reader")
    bucket = "private-" + token
    garage("bucket", "create", bucket)
    garage("bucket", "allow", "--read", "--write", bucket, "--key", store["access_key"])
    return curl_config(directory / "reader.curl", access[1], secret[1]), store | {"bucket": bucket}


def start_origin(stack, socket, store, reader):
    counts = {"requests": 0, "bytes": 0}

    class Origin(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            path = urlsplit(self.path).path
            if not path.startswith("/releases/"):
                self.send_error(404)
                return
            if self.headers.get("Authorization") or self.headers.get("Cookie"):
                self.send_error(502, "Client credentials must not reach the origin")
                return
            status, headers, body = s3(store, reader, path)
            counts["requests"] += 1
            counts["bytes"] += len(body)
            self.send_response(status)
            for name in ("Content-Type", "Content-Encoding", "Cache-Control", "ETag"):
                if value := headers.get(name):
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = stack.enter_context(socketserver.ThreadingUnixStreamServer(str(socket), Origin))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    return counts


def request(origin, path, headers=None, *, method="GET"):
    try:
        response = HTTP.open(Request(origin + path, headers=headers or {}, method=method), timeout=4)
    except HTTPError as error:
        response = error
    with response:
        return response.status, response.headers, response.read(8192)


def start_edge(stack, socket_dir):
    name = "mp-map-cdn-" + secrets.token_hex(8)
    config = Path(__file__).with_suffix(".conf")
    start_container(
        stack, name, "--label", "memoryplanet.test.map-cdn",
        "--user", f"{os.getuid()}:{os.getgid()}", "--read-only",
        "--cap-drop=ALL", "--security-opt=no-new-privileges", "--cpus=1", "--memory=64m",
        "--tmpfs", "/tmp:rw,mode=1777,size=16m",
        "-v", f"{socket_dir}:/run/map-origin:ro", "-v", f"{config}:/etc/nginx/test.conf:ro",
        "-p", "127.0.0.1::8080", "-p", "127.0.0.1::8081", "--entrypoint", "nginx",
        NGINX, "-c", "/etc/nginx/test.conf", "-g", "daemon off;",
    )
    cold, warm = (f"http://127.0.0.1:{published_port(name, port)}" for port in (8080, 8081))
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            if request(cold, "/health")[0] == 204:
                return cold, warm
        except URLError:
            time.sleep(0.1)
    raise RuntimeError("isolated NGINX did not become ready")


def checked_tile(origin, path, outcome, headers=None):
    status, fields, body = request(origin, path, headers)
    if (status, body, fields.get("X-Cache")) != (200, TILE, outcome):
        raise RuntimeError(f"expected a complete tile and {outcome}, received {status} {fields.get('X-Cache')}")
    for name, value in {
        "Content-Type": TILE_TYPE, "Content-Encoding": "gzip",
        "Cache-Control": CACHE_CONTROL, "Access-Control-Allow-Origin": "*",
    }.items():
        if fields.get(name) != value:
            raise RuntimeError(f"tile lost {name}")


def main():
    with tempfile.TemporaryDirectory(prefix="mp-map-cdn-") as work, ExitStack() as stack:
        directory = Path(work)
        store = json.loads(start_object_store(stack, directory / "garage").read_text())
        writer = curl_config(directory / "writer.curl", store["access_key"], store["secret_key"])
        reader, private = reader_and_private_bucket(store, directory)
        paths = [f"/releases/fixture/tiles/5/{index}/0.pbf" for index in range(20)]
        for path in paths:
            status, _, _ = s3(store, writer, path, upload=TILE, headers=(
                f"Content-Type: {TILE_TYPE}", "Content-Encoding: gzip", f"Cache-Control: {CACHE_CONTROL}",
            ))
            if status != 200:
                raise RuntimeError("could not publish a test tile to Garage")
        if s3(store, reader, paths[0], upload=TILE)[0] != 403:
            raise RuntimeError("the map reader unexpectedly has S3 write access")

        private_path = "/api/v1/media/00000000-0000-0000-0000-000000000001/original"
        marker = b"private synthetic attachment"
        if s3(private, writer, private_path, upload=marker)[0] != 200 or s3(private, reader, private_path)[0] != 403:
            raise RuntimeError("the tile reader was not isolated from private storage")

        sockets = directory / "sockets"
        sockets.mkdir()
        counts = start_origin(stack, sockets / "origin.sock", store, reader)
        cold, warm = start_edge(stack, sockets)
        client_headers = {"Cookie": "mp_session=fixture", "Authorization": "Bearer synthetic"}
        for path in paths:
            checked_tile(cold, path, "MISS", client_headers)
        cold_load = counts.copy()
        for path in paths[:-1]:
            checked_tile(warm, path, "MISS")
        before_traffic = counts.copy()
        for path in paths[:-1]:
            checked_tile(warm, path + "?origin=metrics", "HIT")
        checked_tile(warm, paths[-1], "MISS")
        warm_load = {key: counts[key] - before_traffic[key] for key in counts}
        if cold_load != {"requests": len(paths), "bytes": len(paths) * len(TILE)} or warm_load != {"requests": 1, "bytes": len(TILE)}:
            raise RuntimeError("unexpected source traffic in cold or partly warmed cache")

        before_private = counts.copy()
        for endpoint in (cold, warm):
            for method in ("GET", "HEAD"):
                status, fields, body = request(endpoint, private_path, client_headers | {
                    "Range": "bytes=0-6", "If-None-Match": '"test"',
                }, method=method)
                if status != 404 or marker in body or fields.get("X-Cache"):
                    raise RuntimeError("the tile domain accepted a private file route")
        if counts != before_private:
            raise RuntimeError("a private URL reached the tile origin")

        print(json.dumps({"cold": cold_load, "95_percent_hits": warm_load, "private_status": 404}))


if __name__ == "__main__":
    main()
