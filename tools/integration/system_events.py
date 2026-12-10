"""Observe asynchronous results produced by the actual whole-process journey."""

from __future__ import annotations

import json
import time

import shards

QUERY = """
SELECT json_build_array(
    (SELECT count(*) FROM runtime.inbox WHERE producer='media'),
    (SELECT count(*) FROM app.jobs WHERE kind='ASSET_REFRESH' AND state='SUCCEEDED'),
    (SELECT count(*) FROM runtime.quarantine WHERE producer='media' AND resolved_at IS NULL),
    (SELECT count(*) FROM app.jobs WHERE kind='ASSET_REFRESH' AND state='FAILED')
);
"""


def verify_ready_delivery(
    dependencies, check_processes, *, callbacks_deferred=False
) -> dict:
    deadline = time.monotonic() + 20
    totals = [0, 0, 0, 0]
    while True:
        check_processes()
        totals = [0, 0, 0, 0]
        for node in dependencies.nodes:
            shards.owned(node["container"], dependencies.token)
            line = shards.command(
                "docker",
                "exec",
                node["container"],
                "psql",
                "-X",
                "-At",
                "-U",
                "postgres",
                "-d",
                "mp_memories",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                QUERY,
            )
            values = json.loads(line)
            if (
                not isinstance(values, list)
                or len(values) != len(totals)
                or any(type(n) is not int or n < 0 for n in values)
            ):
                raise RuntimeError("invalid ready-event diagnostic result")
            totals = [left + right for left, right in zip(totals, values, strict=True)]
        if totals[2] or totals[3]:
            raise RuntimeError(
                "actual ready notification was quarantined or its refresh failed"
            )
        if totals[0] and totals[1]:
            result = {"inbox_events": totals[0], "completed_refreshes": totals[1]}
            if callbacks_deferred:
                completed, deferred = callback_counts(dependencies)
                if completed or not deferred:
                    raise RuntimeError(
                        "ready outcome was not isolated from direct HTTP result callbacks"
                    )
                result |= {
                    "completed_result_callbacks": completed,
                    "deferred_result_callbacks": deferred,
                }
            return result
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "actual workers did not consume and settle a file-ready event"
            )
        time.sleep(0.1)


def callback_counts(dependencies) -> tuple[int, int]:
    totals = [0, 0]
    query = """
SELECT json_build_array(
    count(*) FILTER(WHERE state='SUCCEEDED'),
    count(*) FILTER(WHERE state='PENDING' AND available_at>clock_timestamp())
) FROM app.jobs WHERE kind='ASSET_RESULT';
"""
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        values = json.loads(
            shards.command(
                "docker",
                "exec",
                node["container"],
                "psql",
                "-X",
                "-At",
                "-U",
                "postgres",
                "-d",
                "mp_media",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                query,
            )
        )
        if (
            not isinstance(values, list)
            or len(values) != 2
            or any(type(n) is not int or n < 0 for n in values)
        ):
            raise RuntimeError("invalid callback diagnostic result")
        totals = [left + right for left, right in zip(totals, values, strict=True)]
    return totals[0], totals[1]


def defer_result_callbacks(dependencies) -> None:
    # Fault injection in newly created, ownership-checked fixture databases.
    # The actual Media workers still publish outbox events and hold durable
    # callback jobs. No production flag, test endpoint or timer is introduced.
    source = r"""
\connect mp_media
CREATE FUNCTION runtime.fixture_defer_result_callback() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kind='ASSET_RESULT' THEN
        NEW.available_at := clock_timestamp()+interval '1 hour';
    END IF;
    RETURN NEW;
END;$$;
CREATE TRIGGER fixture_defer_result_callback BEFORE INSERT ON app.jobs
    FOR EACH ROW EXECUTE FUNCTION runtime.fixture_defer_result_callback();
"""
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        shards.sql(node["container"], source)


def release_result_callbacks(dependencies) -> None:
    # The migration permission inventory intentionally rejects foreign runtime
    # functions. Remove the fixture fault before exercising production migration.
    source = r"""
\connect mp_media
DROP TRIGGER fixture_defer_result_callback ON app.jobs;
DROP FUNCTION runtime.fixture_defer_result_callback();
UPDATE app.jobs SET available_at=clock_timestamp()
    WHERE kind='ASSET_RESULT' AND state='PENDING' AND available_at>clock_timestamp();
"""
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        shards.sql(node["container"], source)


def verify_binding_delivery(dependencies, check_processes) -> dict:
    source_query = """
SELECT json_build_array(
    count(*) FILTER(WHERE dispatched_at IS NOT NULL),
    count(*) FILTER(WHERE dispatched_at IS NULL)
) FROM runtime.outbox WHERE producer='memories'
    AND convert_from(envelope,'UTF8')::jsonb->>'type'='memories.attachment.bound.v1';
"""
    target_query = """
SELECT json_build_array(
    (SELECT count(*) FROM runtime.inbox WHERE producer='memories'),
    (SELECT count(*) FROM app.binding_receipts),
    (SELECT count(*) FROM runtime.quarantine WHERE producer='memories' AND resolved_at IS NULL)
);
"""
    deadline = time.monotonic() + 20
    while True:
        check_processes()
        published, pending = aggregate_counts(
            dependencies, "mp_memories", source_query, 2
        )
        consumed, receipts, quarantined = aggregate_counts(
            dependencies, "mp_media", target_query, 3
        )
        if quarantined:
            raise RuntimeError("actual logical binding was quarantined by Media")
        if (
            published
            and pending == 0
            and consumed == published
            and receipts == published
        ):
            return {
                "published_bindings": published,
                "inbox_events": consumed,
                "binding_receipts": receipts,
            }
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "actual attachment binding events did not settle on both owners"
            )
        time.sleep(0.1)


def aggregate_counts(dependencies, database: str, query: str, width: int) -> list[int]:
    totals = [0] * width
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        values = json.loads(
            shards.command(
                "docker",
                "exec",
                node["container"],
                "psql",
                "-X",
                "-At",
                "-U",
                "postgres",
                "-d",
                database,
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                query,
            )
        )
        if (
            not isinstance(values, list)
            or len(values) != width
            or any(type(n) is not int or n < 0 for n in values)
        ):
            raise RuntimeError("invalid event diagnostic counters")
        totals = [left + right for left, right in zip(totals, values, strict=True)]
    return totals
