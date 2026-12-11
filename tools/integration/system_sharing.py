"""Exercise live cross-owner album grants, attribution and private file reads."""

from __future__ import annotations

import hashlib
import time
import uuid
from contextlib import nullcontext
from urllib.parse import urlencode

from system_http import eventually
from system_scenarios import emit, png_bytes, register, upload


def primary(browser) -> int:
    digest = hashlib.sha256(uuid.UUID(browser.user["id"]).bytes).digest()
    return digest[0] >> 7


def participants(origin, smtp, check):
    owner = register(origin, smtp)
    deadline = time.monotonic() + 90
    while True:
        check()
        editor = register(origin, smtp)
        if primary(editor) != primary(owner):
            return owner, editor
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "could not register participants on both fixture primaries"
            )


def versioned(browser, method, path, body=None, *, expected=(200,)):
    previous = browser.request("GET", path)
    etag = previous.headers.get("etag")
    if not etag:
        raise RuntimeError("mutable public resource did not expose its version")
    return browser.request(
        method, path, body, headers={"If-Match": etag}, expected=expected
    )


def befriend(owner, editor):
    invitation = owner.request(
        "POST",
        "/api/v1/friend-requests",
        {"target_handle": editor.user["handle"]},
        expected=(201,),
    ).json()
    path = "/api/v1/friend-requests/" + invitation["id"]
    current = editor.request("GET", path)
    editor.request(
        "POST", path + "/accept", headers={"If-Match": current.headers["etag"]}
    )
    for first, second in ((owner, editor), (editor, owner)):
        friends = first.request("GET", "/api/v1/friends").json()["items"]
        if not any(item["user_id"] == second.user["id"] for item in friends):
            raise RuntimeError("confirmed friendship was not visible on both primaries")


def ready_memory(browser, path, check):
    def read():
        check()
        value = browser.request("GET", path).json()
        media = value.get("media", [])
        if any(asset["state"] == "FAILED" for asset in media):
            raise RuntimeError("shared album attachment processing failed")
        return (
            value
            if media and all(asset["state"] == "READY" for asset in media)
            else None
        )

    return eventually("shared album file activation", read, timeout=75)


def shared_file(owner, asset):
    return "/api/v1/media/" + asset["id"] + "/original?owner_id=" + owner.user["id"]


def shared_map(editor, owner_id, *, east=69.23):
    viewport = {
        "owner": "friends",
        "author_id": owner_id,
        "west": 69.20,
        "south": 41.25,
        "east": east,
        "north": 41.28,
        "zoom": 18,
    }
    return editor.request("GET", "/api/v1/map/memories?" + urlencode(viewport))


def check_shared_views(editor, owner_id, memory_id, *, visible):
    filters = {"owner": "friends", "author_id": owner_id}
    memory_list = editor.request("GET", "/api/v1/memories?" + urlencode(filters))
    memory_map = shared_map(editor, owner_id)
    expected = [memory_id] if visible else []
    for surface, response in (("list", memory_list), ("map", memory_map)):
        if [item.get("id") for item in response.json()["items"]] != expected:
            raise RuntimeError(f"shared memory did not match expected {surface} visibility")


def privacy_operation(owner, operation_id):
    operation = owner.request(
        "GET", "/api/v1/operations/" + operation_id + "?owner=memories"
    ).json()
    if (
        operation["owner"] != "memories"
        or operation["operation_id"] != operation_id
        or operation["effective"] is not True
    ):
        raise RuntimeError("unexpected album privacy operation")
    return operation["privacy_state"]


def exercise_shared(origin, smtp, check, *, observe=None, revocation_fault=None):
    owner, editor = participants(origin, smtp, check)
    befriend(owner, editor)
    album = owner.request(
        "POST",
        "/api/v1/collections",
        {
            "title": "Shared journey",
            "members": [{"user_id": editor.user["id"], "role": "editor"}],
        },
        expected=(201,),
    ).json()
    owner_id = owner.user["id"]
    album_path = "/api/v1/collections/" + album["id"] + "?owner_id=" + owner_id
    shared = editor.request("GET", album_path).json()
    if shared["owner_id"] != owner_id or not shared["can_edit"]:
        raise RuntimeError("editor did not receive current album permission")
    versioned(owner, "PATCH", album_path, {"title": "Renamed shared journey"})
    renamed = editor.request("GET", album_path).json()
    if not renamed["can_edit"] or renamed["title"] != "Renamed shared journey":
        raise RuntimeError("renaming an album changed its existing grants")
    category = next(
        item
        for item in editor.request("GET", "/api/v1/access-categories").json()["items"]
        if item["is_private_system"]
    )
    memory = editor.request(
        "POST",
        "/api/v1/memories?owner_id=" + owner_id,
        {
            "title": "Added by invited editor",
            "body_markdown": "Shared content with separate storage ownership.",
            "category_id": category["id"],
            "tag_ids": [],
            "collection_ids": [album["id"]],
            "location": {"lon": 69.21627, "lat": 41.26465, "source": "MANUAL"},
            "capture_time": None,
        },
        expected=(201,),
    ).json()
    path = "/api/v1/memories/" + memory["id"] + "?owner_id=" + owner_id
    if memory["owner_id"] != owner_id or memory["created_by"] != editor.user["id"]:
        raise RuntimeError("shared creation confused author and storage owner")
    editor.request("GET", "/api/v1/memories/" + memory["id"], expected=(404,))
    payload = png_bytes()
    upload(
        editor,
        "/api/v1/memories/" + memory["id"] + "/uploads?owner_id=" + owner_id,
        payload,
        "collaboration.png",
        "image/png",
        check,
    )
    current = ready_memory(owner, path, check)
    asset = current["media"][0]
    original = shared_file(owner, asset)
    if owner.request("GET", original).body != payload:
        raise RuntimeError("shared upload lost the storage owner's original")
    # Originals retain author metadata and are owner-only. Invitees view the
    # actual sanitized display variant rather than acquiring raw originals.
    editor.request("GET", original, expected=(404,))
    editor.request("HEAD", original, expected=(404,))
    display = next(
        variant for variant in asset["variants"] if variant["role"] == "DISPLAY"
    )
    content = (
        "/api/v1/media/"
        + asset["id"]
        + "/variants/"
        + display["id"]
        + "/content?owner_id="
        + owner_id
    )
    displayed = owner.request("GET", content).body
    if not displayed or editor.request("GET", content).body != displayed:
        raise RuntimeError("editor did not read the owner's sanitized shared file")
    versioned(editor, "PATCH", path, {"body_markdown": "Edited across owners."})
    if owner.request("GET", path).json()["body_markdown"] != "Edited across owners.":
        raise RuntimeError("editor changed a copy instead of the shared memory")
    usage = {
        role: client.request("GET", "/api/v1/me/storage").json()
        for role, client in (("owner", owner), ("editor", editor))
    }
    if (
        usage["owner"]["original_bytes"] != len(payload)
        or usage["editor"]["committed_bytes"] != 0
    ):
        raise RuntimeError("shared upload was charged to the contributor")
    current = owner.request("GET", path)
    owner.request(
        "POST",
        "/api/v1/memories/" + memory["id"] + "/publish?owner_id=" + owner_id,
        headers={"If-Match": current.headers["etag"]},
    )
    if observe is not None:
        observe(owner, editor, memory)
    versioned(
        owner,
        "PATCH",
        album_path,
        {"members": [{"user_id": editor.user["id"], "role": "viewer"}]},
        expected=(202,),
    )
    viewed = editor.request("GET", path)
    editor.request(
        "PATCH",
        path,
        {"body_markdown": "Must not be applied"},
        headers={"If-Match": viewed.headers["etag"]},
        expected=(404,),
    )
    if editor.request("GET", content).body != displayed:
        raise RuntimeError("viewer lost access to a published shared attachment")
    etag = editor.request("GET", content).headers["etag"]
    if revocation_fault:
        check_shared_views(editor, owner_id, memory["id"], visible=True)
    fault = revocation_fault(owner, editor, memory["id"]) if revocation_fault else nullcontext()
    with fault as confirm_retry:
        operation = versioned(
            owner, "PATCH", album_path, {"members": []}, expected=(202,)
        ).json()
        operation_id = str(uuid.UUID(operation["operation_id"]))
        if confirm_retry:
            if privacy_operation(owner, operation_id) != "APPLIED_PENDING_JOURNAL":
                raise RuntimeError("revocation became durable while a journal copy was down")
            check_shared_views(editor, owner_id, memory["id"], visible=False)
        editor.request("GET", path, expected=(404,))
        for method in ("GET", "HEAD"):
            for headers in ({}, {"If-None-Match": etag}, {"Range": "bytes=0-15"}):
                denied = editor.request(method, content, headers=headers, expected=(404,))
                if "etag" in denied.headers or "content-range" in denied.headers:
                    raise RuntimeError("revoked attachment leaked representation metadata")
                if method == "HEAD" and denied.body:
                    raise RuntimeError("revoked attachment HEAD returned a body")
        if confirm_retry:
            confirm_retry(operation_id)
    if revocation_fault:
        eventually(
            "durable album revocation after journal recovery",
            lambda: privacy_operation(owner, operation_id) == "DURABLE",
        )
        check_shared_views(editor, owner_id, memory["id"], visible=False)
        editor.request("GET", path, expected=(404,))
        editor.request("GET", content, expected=(404,))
        emit(
            "actual_revocation_during_outage",
            map_and_list_hidden=True,
            card_and_file_status=404,
            durable_after_recovery=True,
        )
    if (
        owner.request("GET", original).body != payload
        or owner.request("GET", content).body != displayed
    ):
        raise RuntimeError("revocation removed the storage owner's file")
    snapshot = owner.request("GET", path).json()
    snapshot_usage = owner.request("GET", "/api/v1/me/storage").json()

    def verify_after_schema_upgrade():
        if owner.request("GET", path).json() != snapshot:
            raise RuntimeError("repeated schema preparation changed a saved memory")
        if owner.request("GET", "/api/v1/me/storage").json() != snapshot_usage:
            raise RuntimeError("repeated schema preparation changed owner quota")
        if (
            owner.request("GET", original).body != payload
            or owner.request("GET", content).body != displayed
        ):
            raise RuntimeError("repeated schema preparation lost the owner's files")
        editor.request("GET", path, expected=(404,))
        editor.request("GET", content, expected=(404,))
        editor.request("HEAD", content, expected=(404,))

    emit(
        "actual_shared_album_checked",
        distinct_primaries=True,
        author_preserved=True,
        owner_charged=True,
        viewer_write_denied=True,
        revoked_file_status=404,
        revoked_head_status=404,
    )
    return verify_after_schema_upgrade
