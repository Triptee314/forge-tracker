import re
from datetime import date

import grpc
import psycopg

from forge.tracker.v1 import task_pb2 as tpb
from forge.tracker.v1 import tracker_service_pb2 as pb

from . import auth, db, perms
from .tasks import ABORT, TASK_KEY_RE, add_timeline, is_manager, load, task_key_of

LABEL_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,24}$")
MAX_LABELS, MAX_SUBTASKS, MAX_DEPS = 8, 30, 20


def milestone_msg(row) -> pb.Milestone:
    return pb.Milestone(id=str(row["id"]), name=row["name"], due_date=row["due_date"].isoformat())


def extras_msg(conn, task_id) -> pb.TaskExtras:
    labels = conn.execute(
        "SELECT l.name FROM task_labels tl JOIN labels l ON l.id = tl.label_id WHERE tl.task_id = %s ORDER BY l.name", (task_id,)
    ).fetchall()
    subs = conn.execute("SELECT id, title, is_done FROM subtasks WHERE task_id = %s ORDER BY position, id", (task_id,)).fetchall()
    link_sql = """SELECT t.state, t.title, t.number, p.key FROM task_dependencies d
                  JOIN tasks t ON t.id = d.{other} JOIN projects p ON p.id = t.project_id
                  WHERE d.{mine} = %s ORDER BY p.key, t.number"""
    blocks = conn.execute(link_sql.format(other="blocked_task_id", mine="blocker_task_id"), (task_id,)).fetchall()
    blocked_by = conn.execute(link_sql.format(other="blocker_task_id", mine="blocked_task_id"), (task_id,)).fetchall()
    ms = conn.execute(
        "SELECT m.* FROM milestones m JOIN tasks t ON t.milestone_id = m.id WHERE t.id = %s", (task_id,)
    ).fetchone()
    link = lambda r: pb.TaskLink(task_key=f"{r['key']}-{r['number']}", title=r["title"], state=r["state"])
    return pb.TaskExtras(
        labels=[r["name"] for r in labels],
        subtasks=[pb.Subtask(id=str(s["id"]), title=s["title"], is_done=s["is_done"]) for s in subs],
        blocks=[link(r) for r in blocks],
        blocked_by=[link(r) for r in blocked_by],
        milestone=milestone_msg(ms) if ms else None,
    )


def would_make_a_cycle(conn, blocker_id, blocked_id) -> bool:
    """Adding 'blocker blocks blocked' makes a loop if blocker is already (indirectly) blocked by 'blocked'."""
    row = conn.execute(
        """WITH RECURSIVE downstream(id) AS (
               SELECT blocked_task_id FROM task_dependencies WHERE blocker_task_id = %s
               UNION
               SELECT d.blocked_task_id FROM task_dependencies d JOIN downstream x ON d.blocker_task_id = x.id
           ) SELECT 1 FROM downstream WHERE id = %s""",
        (blocked_id, blocker_id),
    ).fetchone()
    return row is not None


class ExtrasMixin:
    def _manage(self, conn, claims, request, context):
        project, row = load(conn, request.task_key, claims, context, lock=True)
        perms.require_manage(conn, claims, project, context)
        return project, row

    def GetTaskExtras(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context)
            return extras_msg(conn, row["id"])

    def SetTaskLabels(self, request, context):
        claims = auth.authenticate(context)
        names = sorted({n.strip().lower() for n in request.labels if n.strip()})
        if len(names) > MAX_LABELS or any(not LABEL_RE.match(n) for n in names):
            context.abort(ABORT.INVALID_ARGUMENT, f"up to {MAX_LABELS} labels, each lowercase letters, digits or dashes (max 25 characters)")
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            ids = []
            for n in names:
                got = conn.execute(
                    """INSERT INTO labels (project_id, name) VALUES (%s, %s)
                       ON CONFLICT (project_id, name) DO UPDATE SET name = EXCLUDED.name RETURNING id""",
                    (project["id"], n),
                ).fetchone()
                ids.append(got["id"])
            conn.execute("DELETE FROM task_labels WHERE task_id = %s AND NOT (label_id = ANY(%s))", (row["id"], ids))
            for i in ids:
                conn.execute("INSERT INTO task_labels (task_id, label_id) VALUES (%s, %s) ON CONFLICT DO NOTHING", (row["id"], i))
            add_timeline(conn, row["id"], claims.sub, "labels_changed", {"labels": names}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def AddDependency(self, request, context):
        claims = auth.authenticate(context)
        if not TASK_KEY_RE.match(request.blocked_by_key or ""):
            context.abort(ABORT.INVALID_ARGUMENT, "blocked_by_key looks like CHK-142")
        if request.blocked_by_key == request.task_key:
            context.abort(ABORT.INVALID_ARGUMENT, "a task cannot block itself")
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            # the other task must be one this person may see, or we would be confirming that it exists
            _, other = load(conn, request.blocked_by_key, claims, context)
            n = conn.execute("SELECT count(*) AS n FROM task_dependencies WHERE blocked_task_id = %s", (row["id"],)).fetchone()["n"]
            if n >= MAX_DEPS:
                context.abort(ABORT.FAILED_PRECONDITION, f"a task can have at most {MAX_DEPS} blockers")
            if would_make_a_cycle(conn, other["id"], row["id"]):
                context.abort(ABORT.FAILED_PRECONDITION, "that would make a circle: the other task already depends on this one")
            inserted = conn.execute(
                "INSERT INTO task_dependencies (blocker_task_id, blocked_task_id) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING 1",
                (other["id"], row["id"]),
            ).fetchone()
            if inserted:
                add_timeline(conn, row["id"], claims.sub, "dependency_added", {"blocked_by": request.blocked_by_key}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def RemoveDependency(self, request, context):
        claims = auth.authenticate(context)
        if not TASK_KEY_RE.match(request.blocked_by_key or ""):
            context.abort(ABORT.INVALID_ARGUMENT, "blocked_by_key looks like CHK-142")
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            _, other = load(conn, request.blocked_by_key, claims, context)
            gone = conn.execute(
                "DELETE FROM task_dependencies WHERE blocker_task_id = %s AND blocked_task_id = %s RETURNING 1", (other["id"], row["id"])
            ).fetchone()
            if gone:
                add_timeline(conn, row["id"], claims.sub, "dependency_removed", {"blocked_by": request.blocked_by_key}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def CreateMilestone(self, request, context):
        claims = auth.authenticate(context)
        name = request.name.strip()
        if not name or len(name) > 150:
            context.abort(ABORT.INVALID_ARGUMENT, "name is required (max 150 characters)")
        try:
            due = date.fromisoformat(request.due_date)
        except ValueError:
            context.abort(ABORT.INVALID_ARGUMENT, "due_date must look like 2027-01-31")
        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            perms.require_manage(conn, claims, project, context)
            try:
                row = conn.execute(
                    "INSERT INTO milestones (project_id, name, due_date) VALUES (%s, %s, %s) RETURNING *", (project["id"], name, due)
                ).fetchone()
            except psycopg.errors.UniqueViolation:
                context.abort(ABORT.ALREADY_EXISTS, "this project already has a milestone with that name")
            return milestone_msg(row)

    def ListMilestones(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            rows = conn.execute("SELECT * FROM milestones WHERE project_id = %s ORDER BY due_date, name", (project["id"],)).fetchall()
            return pb.ListMilestonesResponse(milestones=[milestone_msg(r) for r in rows])

    def SetTaskMilestone(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            milestone_id, name = None, None
            if request.milestone_id:
                m = conn.execute(
                    "SELECT * FROM milestones WHERE id::text = %s AND project_id = %s", (request.milestone_id, project["id"])
                ).fetchone()
                if m is None:
                    context.abort(ABORT.NOT_FOUND, "milestone not found in this project")
                milestone_id, name = m["id"], m["name"]
            conn.execute("UPDATE tasks SET milestone_id = %s, updated_at = now() WHERE id = %s", (milestone_id, row["id"]))
            add_timeline(conn, row["id"], claims.sub, "milestone_changed", {"milestone": name}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def AddSubtask(self, request, context):
        claims = auth.authenticate(context)
        title = request.title.strip()
        if not title or len(title) > 255:
            context.abort(ABORT.INVALID_ARGUMENT, "title is required (max 255 characters)")
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            count = conn.execute("SELECT count(*) AS n, COALESCE(max(position), 0) AS p FROM subtasks WHERE task_id = %s", (row["id"],)).fetchone()
            if count["n"] >= MAX_SUBTASKS:
                context.abort(ABORT.FAILED_PRECONDITION, f"a task can have at most {MAX_SUBTASKS} sub-tasks")
            conn.execute("INSERT INTO subtasks (task_id, title, position) VALUES (%s, %s, %s)", (row["id"], title, count["p"] + 1))
            add_timeline(conn, row["id"], claims.sub, "subtask_added", {"title": title}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def SetSubtaskDone(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context, lock=True)
            # mentors and admins may tick any item. The person the task is handed to may tick theirs.
            if not (is_manager(conn, claims, project) or str(row["assignee_id"]) == claims.sub):
                context.abort(ABORT.PERMISSION_DENIED, "only a mentor or the assignee can tick sub-tasks")
            if claims.is_bot:
                context.abort(ABORT.PERMISSION_DENIED, "agents cannot change sub-tasks")
            got = conn.execute(
                "UPDATE subtasks SET is_done = %s WHERE id::text = %s AND task_id = %s RETURNING title",
                (request.is_done, request.subtask_id, row["id"]),
            ).fetchone()
            if got is None:
                context.abort(ABORT.NOT_FOUND, "sub-task not found")
            add_timeline(conn, row["id"], claims.sub, "subtask_done" if request.is_done else "subtask_reopened", {"title": got["title"]}, task_key_of(project, row))
            return extras_msg(conn, row["id"])

    def RemoveSubtask(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project, row = self._manage(conn, claims, request, context)
            gone = conn.execute(
                "DELETE FROM subtasks WHERE id::text = %s AND task_id = %s RETURNING title", (request.subtask_id, row["id"])
            ).fetchone()
            if gone is None:
                context.abort(ABORT.NOT_FOUND, "sub-task not found")
            add_timeline(conn, row["id"], claims.sub, "subtask_removed", {"title": gone["title"]}, task_key_of(project, row))
            return extras_msg(conn, row["id"])