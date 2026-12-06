import uuid

from google.protobuf import json_format
from google.protobuf.timestamp_pb2 import Timestamp

from forge.common.v1 import common_pb2


def meta(event_type: str, actor: str, correlation: str, project_id="", task_id=""):
    ts = Timestamp()
    ts.GetCurrentTime()
    return common_pb2.EventMeta(
        event_id=str(uuid.uuid4()),
        event_type=event_type,
        occurred_at=ts,
        correlation_id=correlation,
        actor_member_id=actor,
        project_id=str(project_id),
        task_id=str(task_id),
        schema_version=1,
    )


def enqueue(conn, event_type: str, message) -> None:
    """Save an event in the outbox, using the caller's transaction. The event id doubles
    as the outbox row id, so a retried publish keeps the same id."""
    conn.execute(
        "INSERT INTO outbox_events (id, event_type, payload) VALUES (%s, %s, %s::jsonb)",
        (message.meta.event_id, event_type, json_format.MessageToJson(message)),
    )