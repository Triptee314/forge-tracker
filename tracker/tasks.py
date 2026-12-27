import json
import re
import uuid
from datetime import datetime, time, timezone

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from forge.tracker.v1 import events_pb2 as evpb
from forge.tracker.v1 import task_pb2 as tpb
from forge.tracker.v1 import tracker_service_pb2 as pb

from . import auth, db, members, outbox, perms

TASK_KEY_RE = re.compile(r"^([A-Z]{2,10})-([0-9]{1,9})$")
MENTION_RE = re.compile(r"@([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})")
DEV_STATES = {"TODO", "IN_PROGRESS", "IN_REVIEW", "BLOCKED"}
FIELDS = {"title", "description", "acceptance_criteria", "state", "priority",
          "type", "assignee_id", "reviewer_id", "due_date", "estimate"}
ABORT = grpc.StatusCode


# ---------- small helpers ----------

def is_uuid(v) -> bool:
    try:
        uuid.UUID(v)
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def norm(v):
    return None if v is None else str(v)


def enum_db(enum, value, prefix, context, what):
    """Protobuf enum -> the text we store, e.g. TASK_STATE_IN_REVIEW -> IN_REVIEW."""
    if value == 0:
        context.abort(ABORT.INVALID_ARGUMENT, f"{what} is required")
    return enum.Name(value)[len(prefix):]


def enum_pb(enum, prefix, text):
    return enum.Value(prefix + text)


def ts(dt) -> Timestamp:
    t = Timestamp()
    t.FromDatetime(dt)
    return t


def date_ts(d) -> Timestamp:
    return ts(datetime.combine(d, time.min, tzinfo=timezone.utc))


def parse_key(task_key, context):
    m = TASK_KEY_RE.match(task_key or "")
    if not m:
        context.abort(ABORT.INVALID_ARGUMENT, "task_key looks like CHK-142")
    return m.group(1), int(m.group(2))


def load(conn, task_key, claims, context, lock=False):
    """Find a task the caller may see. get_project hides projects they are not on."""
    pkey, number = parse_key(task_key, context)
    project = perms.get_project(conn, pkey, claims, context)
    sql = "SELECT * FROM tasks WHERE project_id = %s AND number = %s"
    row = conn.execute(sql + (" FOR UPDATE" if lock else ""), (project["id"], number)).fetchone()
    if row is None:
        context.abort(ABORT.NOT_FOUND, "task not found")
    return project, row


def is_manager(conn, claims, project) -> bool:
    return claims.is_admin or "MENTOR" in perms.roles(conn, project["id"], claims.sub)


def task_key_of(project, row) -> str:
    return f"{project['key']}-{row['number']}"


def task_msg(conn, row, project) -> tpb.Task:
    t = tpb.Task(
        id=str(row["id"]),
        project_id=str(row["project_id"]),
        task_key=task_key_of(project, row),
        title=row["title"],
        description=row["description"] or "",
        acceptance_criteria=row["acceptance_criteria"] or "",
        state=enum_pb(tpb.TaskState, "TASK_STATE_", row["state"]),
        priority=enum_pb(tpb.Priority, "PRIORITY_", row["priority"]),
        type=enum_pb(tpb.TaskType, "TASK_TYPE_", row["type"]),
        estimate=row["estimate"] or 0,
        milestone_id=str(row["milestone_id"] or ""),
    )
    if row["assignee_id"]:
        t.assignee_id = str(row["assignee_id"])
        t.assignee.CopyFrom(members.summary(conn, row["assignee_id"]))
    if row["reviewer_id"]:
        t.reviewer_id = str(row["reviewer_id"])
        t.reviewer.CopyFrom(members.summary(conn, row["reviewer_id"]))
    if row["due_date"]:
        t.due_date.CopyFrom(date_ts(row["due_date"]))
    t.created_at.CopyFrom(ts(row["created_at"]))
    t.updated_at.CopyFrom(ts(row["updated_at"]))
    return t


def add_timeline(conn, task_id, actor, kind, payload, key):
    conn.execute(
        """INSERT INTO timeline_events (task_id, actor_id, kind, payload, link_url)
           VALUES (%s, %s, %s, %s::jsonb, %s)""",
        (task_id, actor, kind, json.dumps(payload, default=str), f"/tasks/{key}"),
    )


def emit(conn, event_type, message):
    outbox.enqueue(conn, event_type, message)


def field_value(conn, f, new, project, context):
    """Check one field of an update and return the value to store."""
    if f == "title":
        v = new.title.strip()
        if not v or len(v) > 255:
            context.abort(ABORT.INVALID_ARGUMENT, "title is required (max 255 characters)")
        return v
    if f in ("description", "acceptance_criteria"):
        v = getattr(new, f)
        if len(v) > 20000:
            context.abort(ABORT.INVALID_ARGUMENT, f"{f} is too long")
        return v or None
    if f == "state":
        return enum_db(tpb.TaskState, new.state, "TASK_STATE_", context, "state")
    if f == "priority":
        return enum_db(tpb.Priority, new.priority, "PRIORITY_", context, "priority")
    if f == "type":
        return enum_db(tpb.TaskType, new.type, "TASK_TYPE_", context, "type")
    if f in ("assignee_id", "reviewer_id"):
        v = getattr(new, f)
        if not v:
            return None
        if not is_uuid(v):
            context.abort(ABORT.INVALID_ARGUMENT, f"{f} must be a UUID")
        members.ensure_member(conn, v, context)
        if not perms.roles(conn, project["id"], v):
            context.abort(ABORT.INVALID_ARGUMENT, "that member is not on this project")
        return v
    if f == "due_date":
        return new.due_date.ToDatetime().date() if new.HasField("due_date") else None
    if f == "estimate":
        if new.estimate < 0:
            context.abort(ABORT.INVALID_ARGUMENT, "estimate cannot be negative")
        return new.estimate or None
    context.abort(ABORT.INVALID_ARGUMENT, f"cannot update {f}")


def record_state_change(conn, project, row, actor, corr, old, new):
    key = task_key_of(project, row)
    add_timeline(conn, row["id"], actor, "state_changed", {"from": old, "to": new}, key)
    emit(conn, "task.state_changed", evpb.TaskStateChanged(
        meta=outbox.meta("task.state_changed", actor, corr, project["id"], row["id"]),
        task_key=key,
        from_state=enum_pb(tpb.TaskState, "TASK_STATE_", old),
        to_state=enum_pb(tpb.TaskState, "TASK_STATE_", new),
    ))
    if new == "IN_REVIEW":
        pr = conn.execute(
            "SELECT repo, pr_number FROM pull_requests WHERE task_id = %s ORDER BY id DESC LIMIT 1",
            (row["id"],),
        ).fetchone()
        emit(conn, "task.submitted_for_review", evpb.TaskSubmittedForReview(
            meta=outbox.meta("task.submitted_for_review", actor, corr, project["id"], row["id"]),
            task_key=key,
            repo=pr["repo"] if pr else "",
            pr_number=pr["pr_number"] if pr else 0,
        ))


def record_assignee_change(conn, project, row, actor, corr, old, new):
    key = task_key_of(project, row)
    add_timeline(conn, row["id"], actor, "assignee_changed", {"from": old, "to": new}, key)
    emit(conn, "task.assignee_changed", evpb.TaskAssigneeChanged(
        meta=outbox.meta("task.assignee_changed", actor, corr, project["id"], row["id"]),
        task_key=key,
        from_member_id=old or "",
        to_member_id=new or "",
    ))


# ---------- the calls ----------

class TaskMixin:
    def CreateTask(self, request, context):
        claims = auth.authenticate(context)
        corr = auth.correlation_id(context)
        title = request.title.strip()
        if not title or len(title) > 255:
            context.abort(ABORT.INVALID_ARGUMENT, "title is required (max 255 characters)")
        if len(request.description) > 20000 or len(request.acceptance_criteria) > 20000:
            context.abort(ABORT.INVALID_ARGUMENT, "description is too long")
        ttype = enum_db(tpb.TaskType, request.type, "TASK_TYPE_", context, "type")
        priority = "MEDIUM" if request.priority == 0 else enum_db(
            tpb.Priority, request.priority, "PRIORITY_", context, "priority")

        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            perms.require_manage(conn, claims, project, context)
            if project["status"] != "ACTIVE":
                context.abort(ABORT.FAILED_PRECONDITION, "this project is archived")
            # This UPDATE locks the project row, so two creators can never get the same number.
            number = conn.execute(
                """UPDATE projects SET next_task_number = next_task_number + 1
                   WHERE id = %s RETURNING next_task_number - 1 AS n""",
                (project["id"],),
            ).fetchone()["n"]
            row = conn.execute(
                """INSERT INTO tasks (project_id, number, title, description, acceptance_criteria,
                                      type, priority, created_by)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING *""",
                (project["id"], number, title, request.description or None,
                 request.acceptance_criteria or None, ttype, priority, claims.sub),
            ).fetchone()
            key = task_key_of(project, row)
            add_timeline(conn, row["id"], claims.sub, "created", {"title": title}, key)
            emit(conn, "task.created", evpb.TaskCreated(
                meta=outbox.meta("task.created", claims.sub, corr, project["id"], row["id"]),
                task_key=key, title=title,
                type=request.type,
                priority=enum_pb(tpb.Priority, "PRIORITY_", priority),
                created_by=claims.sub,
            ))
            return task_msg(conn, row, project)

    def GetTask(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context)
            mgr = is_manager(conn, claims, project)
            key = task_key_of(project, row)

            vis = "" if mgr else " AND visibility = 'PUBLIC'"
            comments = conn.execute(
                f"SELECT * FROM comments WHERE task_id = %s{vis} ORDER BY created_at", (row["id"],)
            ).fetchall()
            hide = "" if mgr else " AND kind <> 'comment_internal'"
            events = conn.execute(
                f"SELECT * FROM timeline_events WHERE task_id = %s{hide} ORDER BY created_at", (row["id"],)
            ).fetchall()
            pr = conn.execute(
                "SELECT url FROM pull_requests WHERE task_id = %s ORDER BY id DESC LIMIT 1", (row["id"],)
            ).fetchone()

            return pb.GetTaskResponse(
                task=task_msg(conn, row, project),
                comments=[tpb.Comment(
                    id=str(c["id"]), task_key=key, author_id=str(c["author_id"]),
                    author=members.summary(conn, c["author_id"]), body_md=c["body_md"],
                    visibility=enum_pb(tpb.Visibility, "VISIBILITY_", c["visibility"]),
                    created_at=ts(c["created_at"]),
                ) for c in comments],
                timeline=[tpb.TimelineEvent(
                    id=str(e["id"]), task_key=key,
                    actor_id=str(e["actor_id"] or ""), kind=e["kind"],
                    payload_json=json.dumps(e["payload"]), link_url=e["link_url"] or "",
                    created_at=ts(e["created_at"]),
                ) for e in events],
                pull_request_url=pr["url"] if pr else "",
            )

    def ListTasks(self, request, context):
        claims = auth.authenticate(context)
        size = request.page_size if 0 < request.page_size <= 200 else 50
        try:
            offset = int(request.page_token or 0)
            if offset < 0:
                raise ValueError
        except ValueError:
            context.abort(ABORT.INVALID_ARGUMENT, "bad page_token")

        where, params = [], []
        with db.pool.connection() as conn:
            if request.project_key:
                project = perms.get_project(conn, request.project_key, claims, context)
                where.append("t.project_id = %s")
                params.append(project["id"])
            elif not perms.sees_all(claims):
                where.append("t.project_id IN (SELECT project_id FROM project_members WHERE member_id = %s)")
                params.append(claims.sub)
            if request.state:
                where.append("t.state = %s")
                params.append(enum_db(tpb.TaskState, request.state, "TASK_STATE_", context, "state"))
            if request.assignee_id:
                if not is_uuid(request.assignee_id):
                    context.abort(ABORT.INVALID_ARGUMENT, "assignee_id must be a UUID")
                where.append("t.assignee_id = %s")
                params.append(request.assignee_id)
            if request.mine_only:
                where.append("t.assignee_id = %s")
                params.append(claims.sub)

            sql = "SELECT t.*, p.key AS project_key FROM tasks t JOIN projects p ON p.id = t.project_id"
            if where:
                sql += " WHERE " + " AND ".join(where)
            sql += " ORDER BY p.key, t.number LIMIT %s OFFSET %s"
            rows = conn.execute(sql, params + [size + 1, offset]).fetchall()

            more = len(rows) > size
            return pb.ListTasksResponse(
                tasks=[task_msg(conn, r, {"key": r["project_key"]}) for r in rows[:size]],
                next_page_token=str(offset + size) if more else "",
            )

    def UpdateTask(self, request, context):
        claims = auth.authenticate(context)
        corr = auth.correlation_id(context)
        mask = list(request.update_mask)
        if not mask:
            context.abort(ABORT.INVALID_ARGUMENT, "update_mask is required")
        bad = set(mask) - FIELDS
        if bad:
            context.abort(ABORT.INVALID_ARGUMENT, f"cannot update: {', '.join(sorted(bad))}")

        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context, lock=True)
            mgr = is_manager(conn, claims, project)
            updates = {f: field_value(conn, f, request.task, project, context) for f in dict.fromkeys(mask)}

            if not mgr:
                own = norm(row["assignee_id"]) == claims.sub
                ok = (set(updates) == {"state"} and own and updates["state"] in DEV_STATES
                      and row["state"] not in ("DONE", "CANCELLED"))
                if not ok:
                    context.abort(ABORT.PERMISSION_DENIED,
                                  "you can only move your own tasks between To Do, In Progress, In Review and Blocked")
            if claims.is_bot and ("assignee_id" in updates or "reviewer_id" in updates):
                context.abort(ABORT.PERMISSION_DENIED, "agents cannot assign tasks")

            changed = {c: v for c, v in updates.items() if norm(row[c]) != norm(v)}
            if not changed:
                return task_msg(conn, row, project)

            sets = ", ".join(f"{c} = %s" for c in changed)  # column names come from FIELDS only
            new_row = conn.execute(
                f"UPDATE tasks SET {sets}, updated_at = now() WHERE id = %s RETURNING *",
                list(changed.values()) + [row["id"]],
            ).fetchone()

            for col, value in changed.items():
                if col == "state":
                    record_state_change(conn, project, new_row, claims.sub, corr, row["state"], value)
                elif col == "assignee_id":
                    record_assignee_change(conn, project, new_row, claims.sub, corr,
                                           norm(row["assignee_id"]), norm(value))
                else:
                    add_timeline(conn, row["id"], claims.sub, "field_changed", {"field": col},
                                 task_key_of(project, row))
            return task_msg(conn, new_row, project)

    def Handoff(self, request, context):
        claims = auth.authenticate(context)
        corr = auth.correlation_id(context)
        if claims.is_bot:
            context.abort(ABORT.PERMISSION_DENIED, "agents cannot assign tasks")
        note = request.note.strip()
        if not note or len(note) > 5000:
            context.abort(ABORT.INVALID_ARGUMENT, "a handoff needs a note (max 5000 characters)")
        if not is_uuid(request.to_member_id):
            context.abort(ABORT.INVALID_ARGUMENT, "to_member_id must be a UUID")
        if request.to_member_id == claims.sub:
            context.abort(ABORT.INVALID_ARGUMENT, "you cannot hand a task off to yourself")

        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context, lock=True)
            perms.require_manage(conn, claims, project, context)
            members.ensure_member(conn, request.to_member_id, context)
            if "DEVELOPER" not in perms.roles(conn, project["id"], request.to_member_id):
                context.abort(ABORT.FAILED_PRECONDITION, "that member is not a developer on this project")

            old_assignee = norm(row["assignee_id"])
            new_state = "TODO" if row["state"] == "BACKLOG" else row["state"]
            new_row = conn.execute(
                "UPDATE tasks SET assignee_id = %s, state = %s, updated_at = now() WHERE id = %s RETURNING *",
                (request.to_member_id, new_state, row["id"]),
            ).fetchone()
            conn.execute(
                "INSERT INTO handoffs (task_id, from_member_id, to_member_id, note) VALUES (%s, %s, %s, %s)",
                (row["id"], claims.sub, request.to_member_id, note),
            )
            key = task_key_of(project, row)
            add_timeline(conn, row["id"], claims.sub, "handoff",
                         {"from": claims.sub, "to": request.to_member_id, "note": note}, key)
            emit(conn, "task.handed_off", evpb.TaskHandedOff(
                meta=outbox.meta("task.handed_off", claims.sub, corr, project["id"], row["id"]),
                task_key=key, from_member_id=claims.sub, to_member_id=request.to_member_id, note=note,
            ))
            if old_assignee != request.to_member_id:
                record_assignee_change(conn, project, new_row, claims.sub, corr, old_assignee,
                                       request.to_member_id)
            if new_state != row["state"]:
                record_state_change(conn, project, new_row, claims.sub, corr, row["state"], new_state)
            return task_msg(conn, new_row, project)

    def AddComment(self, request, context):
        claims = auth.authenticate(context)
        corr = auth.correlation_id(context)
        body = request.body_md.strip()
        if not body or len(body) > 10000:
            context.abort(ABORT.INVALID_ARGUMENT, "comment is required (max 10000 characters)")
        visibility = "PUBLIC" if request.visibility == 0 else enum_db(
            tpb.Visibility, request.visibility, "VISIBILITY_", context, "visibility")

        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context)
            if visibility == "INTERNAL" and not (claims.is_bot or is_manager(conn, claims, project)):
                context.abort(ABORT.PERMISSION_DENIED, "only mentors can write internal comments")
            c = conn.execute(
                """INSERT INTO comments (task_id, author_id, body_md, visibility)
                   VALUES (%s, %s, %s, %s) RETURNING *""",
                (row["id"], claims.sub, body, visibility),
            ).fetchone()

            # Mentions look like @<member id>. Keep only people who are on this project.
            wanted = list({m.lower() for m in MENTION_RE.findall(body)})
            mentioned = []
            if wanted:
                mentioned = [str(r["member_id"]) for r in conn.execute(
                    "SELECT DISTINCT member_id FROM project_members WHERE project_id = %s AND member_id::text = ANY(%s)",
                    (project["id"], wanted),
                ).fetchall()]

            key = task_key_of(project, row)
            kind = "comment_internal" if visibility == "INTERNAL" else "comment"
            add_timeline(conn, row["id"], claims.sub, kind, {"comment_id": str(c["id"])}, key)
            emit(conn, "comment.added", evpb.CommentAdded(
                meta=outbox.meta("comment.added", claims.sub, corr, project["id"], row["id"]),
                task_key=key, comment_id=str(c["id"]),
                visibility=enum_pb(tpb.Visibility, "VISIBILITY_", visibility),
                mentioned_member_ids=mentioned,
            ))
            return tpb.Comment(
                id=str(c["id"]), task_key=key, author_id=str(c["author_id"]),
                author=members.summary(conn, c["author_id"]), body_md=c["body_md"],
                visibility=enum_pb(tpb.Visibility, "VISIBILITY_", visibility),
                created_at=ts(c["created_at"]),
            )
    def SearchTasks(self, request, context):
        claims = auth.authenticate(context)
        q = request.query.strip()
        if not q or len(q) > 100:
            context.abort(ABORT.INVALID_ARGUMENT, "query is required (max 100 characters)")
        # In a LIKE pattern, % and _ are wildcards. Escape them so a search for "50%" finds "50%".
        like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        where = ["(t.title ILIKE %s OR t.description ILIKE %s OR (p.key || '-' || t.number::text) ILIKE %s)"]
        params = [like, like, like]

        with db.pool.connection() as conn:
            if request.project_key:
                project = perms.get_project(conn, request.project_key, claims, context)
                where.append("t.project_id = %s")
                params.append(project["id"])
            elif not perms.sees_all(claims):
                where.append("t.project_id IN (SELECT project_id FROM project_members WHERE member_id = %s)")
                params.append(claims.sub)
            rows = conn.execute(
                "SELECT t.*, p.key AS project_key FROM tasks t JOIN projects p ON p.id = t.project_id"
                " WHERE " + " AND ".join(where) + " ORDER BY t.updated_at DESC LIMIT 50",
                params,
            ).fetchall()
            return pb.ListTasksResponse(
                tasks=[task_msg(conn, r, {"key": r["project_key"]}) for r in rows]
            )