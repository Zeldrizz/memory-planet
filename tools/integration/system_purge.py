"""Check physical cleanup of rejected uploads and expired memories."""

from __future__ import annotations

import hashlib
import json
import subprocess
from urllib.parse import quote, urlsplit
from uuid import UUID

import shards
from system_http import eventually
from system_scenarios import emit, png_bytes, upload
from system_sharing import befriend, participants, primary, ready_memory


def query(dependencies, node, service, sql):
    container = dependencies.nodes[node]["container"]
    shards.owned(container, dependencies.token)
    return json.loads(
        shards.command(
            "docker", "exec", container,
            "psql", "-XAt", "-U", "postgres", "-d", "mp_" + service,
            "-v", "ON_ERROR_STOP=1", "-c", sql,
        )
    )


def object_status(store, key):
    endpoint = urlsplit(store["endpoint"])
    if endpoint.scheme != "http" or endpoint.hostname != "127.0.0.1" or not endpoint.port:
        raise RuntimeError("object probe requires the loopback Garage fixture")
    url = store["endpoint"] + "/" + quote(store["bucket"], safe="") + "/" + quote(key)
    config = "user = " + json.dumps(store["access_key"] + ":" + store["secret_key"]) + "\n"
    response = subprocess.run(
        [
            "curl", "--disable", "--silent", "--head", "--output", "/dev/null",
            "--write-out", "%{http_code}", "--max-time", "10", "--noproxy", "*",
            "--aws-sigv4", "aws:amz:" + store["region"] + ":s3",
            "--config", "-", "--url", url,
        ],
        input=config, text=True, capture_output=True, timeout=12, check=False,
    )
    if response.returncode != 0 or not response.stdout.isascii() or not response.stdout.isdigit():
        raise RuntimeError("could not check a known key in the Garage fixture")
    return int(response.stdout)


def verify_rejected_upload(owner, dependencies, check, root, owner_id):
    addressing = "?owner_id=" + owner_id
    storage_path = "/api/v1/me/storage"
    before = owner.request("GET", storage_path).json()
    payload = png_bytes()
    # Garage receives the actual part checksum. The complete-file checksum
    # instead describes different bytes of the same length.
    incorrect = hashlib.sha256(bytes(len(payload))).hexdigest()
    session = upload(
        owner, root + "/uploads" + addressing, payload, "rejected.png", "image/png",
        check, expected_digest=incorrect,
    )
    asset_id = str(UUID(session["asset_id"]))
    upload_id = str(UUID(session["upload_id"]))
    node = primary(owner)

    def rejected():
        check()
        assets = owner.request("GET", root + addressing).json()["media"]
        asset = next((item for item in assets if item["id"] == asset_id), None)
        if asset and asset["state"] == "READY":
            raise RuntimeError("an upload with a false whole-file checksum became READY")
        return asset and asset["state"] == "FAILED"

    eventually("checksum rejection visible to the owner", rejected, timeout=60)
    owner.request("GET", f"/api/v1/media/{asset_id}/original" + addressing, expected=(404,))

    def cleanup_receipt():
        check()
        return query(dependencies, node, "memories", f"""
            SELECT to_json(EXISTS (
                SELECT 1 FROM app.attachment_actions action
                JOIN app.privacy_intents intent ON intent.id=action.privacy_intent_id
                WHERE action.owner_id='{owner_id}' AND action.asset_id='{asset_id}'
                    AND action.kind='CANCEL_UPLOAD' AND action.reason='REJECTED'
                    AND action.receipt->>'state'='COMPLETE' AND intent.state='DURABLE'
            ))
        """)

    eventually("durable rejection cleanup receipt", cleanup_receipt, timeout=90, interval=1)
    deleted = query(dependencies, node, "media", f"""
        SELECT json_build_object('key', b.object_key, 'consistent',
            a.state='PURGED' AND a.failure_code='original_integrity_mismatch'
            AND NOT a.original_available AND b.state='DELETED' AND b.accounted_bytes=0
            AND b.actual_bytes=u.expected_bytes AND u.reservation_settled
            AND NOT EXISTS (SELECT 1 FROM app.physical_variants v WHERE v.asset_id=a.id)
        )
        FROM app.physical_assets a
        JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id
        JOIN app.blob_objects b ON b.id=a.original_blob_id AND b.owner_id=a.owner_id
        WHERE a.owner_id='{owner_id}' AND a.id='{asset_id}' AND u.id='{upload_id}'
    """)
    after = owner.request("GET", storage_path).json()
    if not deleted["consistent"] or object_status(dependencies.objects, deleted["key"]) != 404:
        raise RuntimeError("rejected original remained available or accounted")
    for key in ("committed_bytes", "reserved_bytes"):
        if before[key] != after[key]:
            raise RuntimeError("rejected upload changed the owner's final quota usage")
    emit("actual_upload_checksum_rejected", transferred_bytes=len(payload),
         original_status=404, durable_cleanup=True, quota_restored=True)


def verify_purge(origin, dependencies, check):
    owner, editor = participants(origin, dependencies.smtp, check)
    befriend(owner, editor)
    album = owner.request(
        "POST",
        "/api/v1/collections",
        {
            "title": "Trash verification",
            "members": [{"user_id": editor.user["id"], "role": "editor"}],
        },
        expected=(201,),
    ).json()
    memory = owner.request(
        "POST",
        "/api/v1/memories",
        {
            "title": "Retained during trash",
            "body_markdown": "Synthetic text to be erased after both confirmations.",
            "collection_ids": [album["id"]],
            "location": {"lon": 69.25, "lat": 41.31, "source": "MANUAL"},
        },
        expected=(201,),
    ).json()
    owner_id = str(UUID(owner.user["id"]))
    memory_id = str(UUID(memory["id"]))
    root = "/api/v1/memories/" + memory_id
    by_owner = "?owner_id=" + owner_id

    def change(method, action="", expected=(200,)):
        current = owner.request("GET", root + by_owner)
        return owner.request(
            method,
            root + action + by_owner,
            headers={"If-Match": current.headers["etag"]},
            expected=expected,
        )

    change("POST", "/publish")
    payload = png_bytes()
    session = upload(
        owner, root + "/uploads" + by_owner, payload, "expiry.png", "image/png",
        check, replay_completion=True,
    )
    asset = ready_memory(owner, root + by_owner, check)["media"][0]
    asset_id = str(UUID(asset["id"]))
    display_variant = next(item for item in asset["variants"] if item["role"] == "DISPLAY")
    display = str(UUID(display_variant["id"]))
    display_path = f"/api/v1/media/{asset_id}/variants/{display}/content" + by_owner
    original_path = f"/api/v1/media/{asset_id}/original" + by_owner
    editor.request("GET", root + by_owner)
    editor.request("GET", display_path)
    if owner.request("GET", original_path).body != payload:
        raise RuntimeError("purge fixture did not store the original")
    node = primary(owner)
    asset_predicate = f"owner_id='{owner_id}' AND asset_id='{asset_id}'"
    blobs = query(
        dependencies, node, "media",
        f"""SELECT coalesce(json_agg(object_key ORDER BY object_key),'[]')
        FROM app.blob_objects WHERE {asset_predicate} AND state='AVAILABLE'""",
    )
    if len(blobs) < 2 or any(object_status(dependencies.objects, key) != 200 for key in blobs):
        raise RuntimeError("original and rendered objects must be present in Garage before expiry")

    upload_id = str(UUID(session["upload_id"]))
    completions = query(dependencies, node, "media", f"""
        SELECT count(*) FROM app.jobs
        WHERE owner_id='{owner_id}' AND aggregate_id='{upload_id}'
            AND kind='UPLOAD_COMPLETE' AND state='SUCCEEDED'
    """)
    if completions != 1:
        raise RuntimeError("replaying completion did not preserve a single transfer job")
    verify_rejected_upload(owner, dependencies, check, root, owner_id)

    change("DELETE", expected=(202,))
    editor.request("GET", root + by_owner, expected=(404,))
    editor.request("GET", display_path, expected=(404,))
    change("POST", "/restore")
    editor.request("GET", root + by_owner, expected=(404,))
    editor.request("GET", display_path, expected=(404,))
    if owner.request("GET", original_path).body != payload:
        raise RuntimeError("restoring from trash did not preserve the owner's file")
    change("DELETE", expected=(202,))
    aged = query(
        dependencies, node, "memories",
        f"""WITH changed AS (
          UPDATE app.memories SET trashed_at=now()-interval '31 days',purge_after=now()-interval '1 day'
          WHERE owner_id='{owner_id}' AND id='{memory_id}' AND state='TRASHED' RETURNING 1
        ) SELECT count(*) FROM changed""",
    )
    if aged != 1:
        raise RuntimeError("could not advance the synthetic trash deadline")
    emit("actual_trash_deadline_elapsed", synthetic_fixture=True)

    def complete():
        check()
        return query(
            dependencies, node, "memories",
            f"""SELECT to_json(m.state='PURGED' AND m.title='' AND m.body_markdown='' AND m.approved_location IS NULL
              AND a.state='PURGED' AND a.descriptor='{{}}'::jsonb
              AND EXISTS(SELECT 1 FROM app.attachment_actions action
                JOIN app.privacy_intents intent ON intent.id=action.privacy_intent_id
                WHERE action.asset_id=a.id AND action.owner_id=m.owner_id AND action.kind='DETACH'
                  AND action.receipt->>'state'='COMPLETE' AND intent.action='MEMORY_PURGE'
                  AND intent.state='DURABLE' AND intent.journal_reference=intent.envelope_hash))
            FROM app.memories m JOIN app.attachment_slots a ON a.memory_id=m.id AND a.owner_id=m.owner_id
            WHERE m.owner_id='{owner_id}' AND m.id='{memory_id}' AND a.id='{asset_id}'""",
        )

    eventually("background purge and its Media receipt", complete, timeout=145, interval=2)
    accounted = query(
        dependencies, node, "media",
        f"""SELECT to_json(committed_bytes=0 AND reserved_bytes=0 AND NOT EXISTS (
          SELECT 1 FROM app.blob_objects WHERE {asset_predicate} AND (state<>'DELETED' OR accounted_bytes<>0)
        )) FROM app.storage_accounts WHERE owner_id='{owner_id}'""",
    )
    if not accounted or any(object_status(dependencies.objects, key) != 404 for key in blobs):
        raise RuntimeError("confirmed purge left object keys or a quota charge")
    owner.request("GET", root + by_owner, expected=(404,))
    owner.request("GET", original_path, expected=(404,))
    emit(
        "actual_memory_purge_complete",
        objects_absent=len(blobs),
        quota_released=True,
        memory_scrubbed=True,
        editor_access_revoked=True,
    )
