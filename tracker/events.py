import asyncio
import json
import logging
import threading
import uuid

import grpc
import nats
from google.protobuf import json_format
from nats.errors import TimeoutError as NatsTimeout
from nats.js.api import ConsumerConfig, StorageType, StreamConfig
from nats.js.errors import NotFoundError

from forge.identity.v1 import events_pb2 as idev
from forge.identity.v1 import identity_service_pb2 as ipb
from forge.identity.v1 import identity_service_pb2_grpc as igrpc

from . import config, db, members
from .tasks import add_timeline, record_assignee_change

log = logging.getLogger("tracker.events")

STREAM = "TRACKER"
SUBJECTS = ["task.>", "comment.>", "project.>", "review.>"]
MEMBER_MESSAGES = {
    "member.created": idev.MemberCreated,
    "member.updated": idev.MemberUpdated,
    "member.deactivated": idev.MemberDeactivated,
}


# ---------------- sending (outbox -> NATS) ----------------

def _fetch_unsent():
    with db.pool.connection() as conn:
        return conn.execute(
            """SELECT id::text AS id, event_type, payload FROM outbox_events
               WHERE published_at IS NULL ORDER BY created_at LIMIT 50"""
        ).fetchall()


def _mark_sent(event_id: str) -> None:
    with db.pool.connection() as conn:
        conn.execute("UPDATE outbox_events SET published_at = now() WHERE id = %s", (event_id,))


async def _ensure_stream(js) -> None:
    try:
        await js.stream_info(STREAM)
    except NotFoundError:
        await js.add_stream(StreamConfig(
            name=STREAM, subjects=SUBJECTS, storage=StorageType.FILE, max_age=7 * 24 * 3600,
        ))


async def publisher(js) -> None:
    ready = False
    while True:
        await asyncio.sleep(1)
        try:
            if not ready:
                await _ensure_stream(js)
                ready = True
            rows = await asyncio.to_thread(_fetch_unsent)
            for r in rows:
                # The message id lets JetStream drop an exact duplicate if we crash after sending.
                await js.publish(r["event_type"], json.dumps(r["payload"]).encode(),
                                 headers={"Nats-Msg-Id": r["id"]})
                await asyncio.to_thread(_mark_sent, r["id"])
            if rows:
                log.info("published %d events", len(rows))
        except Exception as err:  # keep going: the rows stay in the outbox until they are sent
            log.warning("publish: %s", err)


# ---------------- receiving (member events -> cache) ----------------

def _deactivate(conn, ev) -> None:
    mid = ev.member_id
    conn.execute(
        """UPDATE member_cache SET is_active = FALSE, version = %s, updated_at = now()
           WHERE member_id = %s AND version < %s""",
        (ev.version, mid, ev.version),
    )
    actor = ev.meta.actor_member_id or mid
    corr = ev.meta.correlation_id or str(uuid.uuid4())

    # Open tasks that belonged to this person lose them, and the timeline says why.
    rows = conn.execute(
        """SELECT t.*, p.key AS pkey FROM tasks t JOIN projects p ON p.id = t.project_id
           WHERE (t.assignee_id = %s OR t.reviewer_id = %s) AND t.state NOT IN ('DONE', 'CANCELLED')
           FOR UPDATE OF t""",
        (mid, mid),
    ).fetchall()
    for r in rows:
        project = {"id": r["project_id"], "key": r["pkey"]}
        key = f"{r['pkey']}-{r['number']}"
        add_timeline(conn, r["id"], actor, "member_deactivated",
                     {"member": mid, "reason": ev.reason}, key)
        if str(r["assignee_id"]) == mid:
            conn.execute("UPDATE tasks SET assignee_id = NULL, updated_at = now() WHERE id = %s", (r["id"],))
            record_assignee_change(conn, project, r, actor, corr, mid, None)
        if str(r["reviewer_id"]) == mid:
            conn.execute("UPDATE tasks SET reviewer_id = NULL, updated_at = now() WHERE id = %s", (r["id"],))
    if rows:
        log.info("unassigned %d open tasks of deactivated member %s", len(rows), mid)


def handle(subject: str, data: bytes) -> None:
    cls = MEMBER_MESSAGES.get(subject)
    if cls is None:
        return
    ev = json_format.Parse(data, cls(), ignore_unknown_fields=True)
    with db.pool.connection() as conn:  # one transaction: the marker and the change commit together
        first = conn.execute(
            """INSERT INTO processed_events (event_id, event_type) VALUES (%s, %s)
               ON CONFLICT DO NOTHING RETURNING event_id""",
            (ev.meta.event_id, subject),
        ).fetchone()
        if first is None:
            log.info("duplicate %s %s skipped", subject, ev.meta.event_id)
            return
        if subject == "member.deactivated":
            _deactivate(conn, ev)
        else:
            members.store_summary(conn, ev.member)


async def consumer(js) -> None:
    psub = None
    while True:
        try:
            if psub is None:  # waits until Identity has created its MEMBER stream
                psub = await js.pull_subscribe(
                    "member.>", durable="tracker", stream="MEMBER",
                    config=ConsumerConfig(max_deliver=5, ack_wait=30),
                )
                log.info("listening for member events")
            msgs = await psub.fetch(10, timeout=2)
        except NatsTimeout:
            continue
        except Exception as err:
            log.warning("consumer: %s", err)
            psub = None
            await asyncio.sleep(3)
            continue
        for m in msgs:
            try:
                await asyncio.to_thread(handle, m.subject, m.data)
                await m.ack()  # only after the database commit
            except Exception as err:
                log.error("could not handle %s: %s", m.subject, err)
                await m.nak()  # NATS will deliver it again, up to 5 times


# ---------------- start-up ----------------

def backfill() -> None:
    """Fill the cache with everyone Identity already knows. Best effort: events keep it fresh."""
    try:
        token, count = "", 0
        with grpc.insecure_channel(config.IDENTITY_ADDR) as channel:
            stub = igrpc.IdentityServiceStub(channel)
            while True:
                page = stub.ListMemberSummaries(
                    ipb.ListMemberSummariesRequest(page_size=200, page_token=token), timeout=5)
                with db.pool.connection() as conn:
                    for s in page.members:
                        members.store_summary(conn, s)
                count += len(page.members)
                token = page.next_page_token
                if not token:
                    break
        log.info("cache backfill done (%d members)", count)
    except Exception as err:
        log.warning("cache backfill skipped: %s", err)


async def run() -> None:
    while True:
        try:
            nc = await nats.connect(config.NATS_URL, name="tracker", max_reconnect_attempts=-1)
            break
        except Exception as err:
            log.warning("waiting for nats: %s", err)
            await asyncio.sleep(3)
    log.info("connected to nats")
    js = nc.jetstream()
    await asyncio.to_thread(backfill)
    await asyncio.gather(publisher(js), consumer(js))


def start() -> None:
    threading.Thread(target=lambda: asyncio.run(run()), daemon=True, name="events").start()