"""Public HTTP scenarios; every owner and every authorization check is real."""

from __future__ import annotations

import hashlib
import io
import json
import secrets
import struct
import urllib.parse
import urllib.request
import uuid
import zipfile
import zlib

from system_http import Browser, eventually


def emit(stage: str, **fields):
    print(json.dumps({"stage": stage, **fields}), flush=True)


def register_account(origin, smtp):
    browser = Browser(origin)
    handle = "journey_" + secrets.token_hex(5)
    email = handle + "@example.test"
    password = "Memory-Planet-" + secrets.token_urlsafe(24)
    browser.request(
        "POST",
        "/api/v1/auth/register",
        {
            "email": email,
            "handle": handle,
            "display_name": "Native journey",
            "password": password,
            "locale": "ru",
        },
        expected=(202,),
    )
    token = smtp.verification_token(email)
    browser.request(
        "POST",
        "/api/v1/auth/verify-email",
        {"token": token, "password": password},
        expected=(204,),
    )
    browser.login(email, password)
    emit("actual_registration_verification_login")
    return browser, {
        "email": email,
        "password": password,
        "user_id": browser.user["id"],
    }


def register(origin, smtp):
    return register_account(origin, smtp)[0]


def png_bytes() -> bytes:
    def chunk(kind, raw):
        return (
            struct.pack(">I", len(raw))
            + kind
            + raw
            + struct.pack(">I", zlib.crc32(kind + raw) & 0xFFFFFFFF)
        )

    rows = b"".join(b"\0" + bytes([40, 80, 160, 255]) * 16 for _ in range(16))
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", 16, 16, 8, 6, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


def upload(
    browser, path: str, payload: bytes, filename: str, mime: str, check,
    *, expected_digest=None, replay_completion=False,
):
    part_digest = hashlib.sha256(payload).hexdigest()
    whole_digest = part_digest if expected_digest is None else expected_digest
    response = browser.request(
        "POST",
        path,
        {
            "filename": filename,
            "expected_bytes": len(payload),
            "declared_mime": mime,
            "expected_sha256": whole_digest,
        },
        expected=(201,),
    ).json()
    session = response.get("upload", response)
    upload_id = session["upload_id"]
    owner = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query).get(
        "owner_id", [browser.user["id"]]
    )[0]
    upload_path = "/api/v1/uploads/" + upload_id + "?owner_id=" + owner

    def initialized():
        check()
        current = browser.request("GET", upload_path).json()
        if current["state"] in ("FAILED", "CANCELLED", "EXPIRED"):
            raise RuntimeError("upload initialization failed: " + current["state"])
        return current if current["state"] == "UPLOADING" else None

    session = eventually("multipart initialization", initialized, timeout=40)
    # The fixture is small enough for one part, while the actual Media API
    # declares and signs it; no repository or object key is injected by tests.
    if len(payload) > session["part_size"]:
        raise RuntimeError("fixture must fit one declared multipart part")
    part = {"part_number": 1, "bytes": len(payload), "sha256": part_digest}
    target = browser.request(
        "POST",
        "/api/v1/uploads/" + upload_id + "/part-urls?owner_id=" + owner,
        {"parts": [part]},
    ).json()["parts"][0]
    request = urllib.request.Request(
        target["url"], data=payload, headers=target["headers"], method="PUT"
    )
    with urllib.request.urlopen(request, timeout=15) as result:
        if result.status != 200 or not result.headers.get("ETag"):
            raise RuntimeError("actual S3 did not acknowledge a signed part")
        part["etag"] = result.headers["ETag"]
        result.read(1024)
    complete_path = "/api/v1/uploads/" + upload_id + "/complete?owner_id=" + owner
    completion = {"parts": [part], "expected_sha256": whole_digest}
    headers = {"Idempotency-Key": str(uuid.uuid4())}
    for _ in range(2 if replay_completion else 1):
        browser.request(
            "POST", complete_path, completion, headers=headers, expected=(200, 202, 204),
        )
    emit(
        "signed_multipart_uploaded", purpose=session.get("purpose"), bytes=len(payload)
    )
    return session


def exercise(origin, smtp, check):
    browser = register(origin, smtp)
    page = browser.request("GET", "/")
    if b"<html" not in page.body.lower():
        raise RuntimeError("BFF did not serve the built frontend")
    categories = browser.request("GET", "/api/v1/access-categories").json()["items"]
    private = next(value for value in categories if value.get("is_private_system"))
    memory = browser.request(
        "POST",
        "/api/v1/memories",
        {
            "title": "Actual full-service journey",
            "body_markdown": "Original content preserved through export and import.",
            "category_id": private["id"],
            "tag_ids": [],
            "collection_ids": [],
            "location": {"lon": 69.21627, "lat": 41.26465, "source": "MANUAL"},
            "capture_time": None,
        },
        expected=(201,),
    ).json()
    path = "/api/v1/memories/" + memory["id"] + "?owner_id=" + browser.user["id"]
    current = browser.request("GET", path).json()
    if current["title"] != memory["title"] or current["owner_id"] != browser.user["id"]:
        raise RuntimeError("actual creation/read disagreed on current owner")
    emit("actual_memory_created_and_read")
    payload = png_bytes()
    upload(
        browser,
        "/api/v1/memories/" + memory["id"] + "/uploads",
        payload,
        "fixture.png",
        "image/png",
        check,
    )

    def ready():
        check()
        value = browser.request("GET", path).json()
        attachments = value.get("media", [])
        failed = [asset for asset in attachments if asset.get("state") == "FAILED"]
        if failed:
            raise RuntimeError("actual codec or activation failed")
        return (
            value
            if attachments
            and all(asset.get("state") == "READY" for asset in attachments)
            else None
        )

    current = eventually("actual codec and Memories activation", ready, timeout=70)
    emit("actual_file_ready_activated", attachments=len(current["media"]))
    archive_round_trip(browser, current, payload, check)


def check_private_content(browser, owner: str, asset: dict, expected_original: bytes):
    path = "/api/v1/media/" + asset["id"] + "/original?owner_id=" + owner
    original = browser.request("GET", path)
    if original.body != expected_original:
        raise RuntimeError("actual private content did not preserve original bytes")
    etag = original.headers.get("etag", "")
    if not etag:
        raise RuntimeError("private content has no entity tag")
    partial = browser.request(
        "GET", path, headers={"Range": "bytes=0-15"}, expected=(206,)
    )
    if partial.body != expected_original[:16]:
        raise RuntimeError("actual private range returned wrong bytes")
    browser.request("GET", path, headers={"If-None-Match": etag}, expected=(304,))
    browser.request(
        "GET",
        path,
        headers={"Range": "bytes=" + str(len(expected_original) + 1) + "-"},
        expected=(416,),
    )
    for value in (
        "bytes=0-15",
        "bytes=" + str(len(expected_original) + 1) + "-",
        "invalid",
    ):
        metadata = browser.request("HEAD", path, headers={"Range": value})
        if (
            metadata.body
            or metadata.headers.get("content-range")
            or int(metadata.headers.get("content-length", "-1"))
            != len(expected_original)
        ):
            raise RuntimeError(
                "actual HEAD did not describe the complete authorized file"
            )
    browser.request(
        "HEAD",
        path,
        headers={"If-None-Match": etag, "Range": "invalid"},
        expected=(304,),
    )
    outsider = Browser(browser.origin)
    outsider.request(
        "HEAD",
        path,
        headers={"If-None-Match": etag, "Range": "bytes=0-15"},
        expected=(401,),
    )
    outsider.request("GET", path, headers={"If-None-Match": etag}, expected=(401,))
    emit(
        "actual_private_content_checked",
        statuses=[200, 206, 304, 416],
        unauthenticated_status=401,
        head_ignores_range=True,
        head_checks_fresh_access=True,
    )
    return path, etag


def archive_round_trip(browser, current, payload, check):
    check_private_content(browser, browser.user["id"], current["media"][0], payload)
    exported = browser.request(
        "POST",
        "/api/v1/archives/exports",
        {"format": "memory-planet", "include_originals": True},
        expected=(202,),
    ).json()
    export_path = "/api/v1/archives/exports/" + exported["id"]

    def export_ready():
        check()
        value = browser.request("GET", export_path).json()
        if value["state"] in ("FAILED", "CANCELLED", "EXPIRED"):
            raise RuntimeError("actual export failed: " + str(value.get("error_code")))
        return value if value["state"] == "READY" else None

    exported = eventually("actual archive export", export_ready, timeout=75)
    archive = browser.request("GET", export_path + "/content").body
    if (
        hashlib.sha256(archive).hexdigest() != exported["sha256"]
        or len(archive) != exported["bytes"]
    ):
        raise RuntimeError("downloaded archive did not match its stored receipt")
    with zipfile.ZipFile(io.BytesIO(archive)) as source:
        manifest = json.loads(source.read("manifest.json"))
        entries = [file for file in source.namelist() if file.startswith("files/")]
        if (
            manifest["memory_count"] != 1
            or len(entries) != 1
            or source.read(entries[0]) != payload
        ):
            raise RuntimeError("actual archive lost a memory or original attachment")
    metadata = browser.request(
        "HEAD", export_path + "/content", headers={"Range": "bytes=0-0"}
    )
    if (
        metadata.body
        or metadata.headers.get("content-range")
        or int(metadata.headers.get("content-length", "-1")) != len(archive)
    ):
        raise RuntimeError("archive HEAD did not preserve full representation metadata")
    emit(
        "actual_export_downloaded_and_verified",
        memories=1,
        originals=1,
        bytes=len(archive),
    )
    session = upload(
        browser,
        "/api/v1/archives/imports",
        archive,
        "round-trip.zip",
        "application/zip",
        check,
    )
    import_path = "/api/v1/archives/imports/" + session["import_id"]

    def import_state(wanted):
        check()
        value = browser.request("GET", import_path).json()
        if value["state"] in ("FAILED", "CANCELLED", "EXPIRED", "PARTIAL"):
            raise RuntimeError("actual import failed: " + str(value.get("error_code")))
        return value if value["state"] == wanted else None

    eventually(
        "actual archive validation", lambda: import_state("READY_TO_APPLY"), timeout=75
    )
    browser.request("POST", import_path + "/apply", {"confirm": True}, expected=(202,))
    eventually(
        "actual archive application", lambda: import_state("COMPLETED"), timeout=90
    )
    items = browser.request("GET", import_path + "/items").json()["items"]
    if (
        len(items) != 1
        or items[0]["status"] != "APPLIED"
        or items[0]["memory_id"] == current["id"]
    ):
        raise RuntimeError("import did not create an independent memory")
    memory_path = (
        "/api/v1/memories/" + items[0]["memory_id"] + "?owner_id=" + browser.user["id"]
    )

    def imported_ready():
        check()
        value = browser.request("GET", memory_path).json()
        attachments = value.get("media", [])
        if any(asset.get("state") == "FAILED" for asset in attachments):
            raise RuntimeError("imported attachment processing failed")
        return (
            value
            if attachments
            and all(asset.get("state") == "READY" for asset in attachments)
            else None
        )

    restored = eventually("actual imported file activation", imported_ready, timeout=75)
    if (
        restored["owner_id"] != browser.user["id"]
        or restored["state"] != "DRAFT"
        or restored["title"] != current["title"]
        or restored["body_markdown"] != current["body_markdown"]
    ):
        raise RuntimeError("import did not preserve content as a private draft")
    path, etag = check_private_content(
        browser, browser.user["id"], restored["media"][0], payload
    )
    browser.request("POST", "/api/v1/auth/logout", expected=(204,))
    browser.request("GET", path, headers={"If-None-Match": etag}, expected=(401,))
    emit("actual_import_completed_and_session_revoked", memories=1, originals=1)
