import re
import uuid

import grpc
import psycopg
from .pipeline import PipelineMixin
from forge.tracker.v1 import events_pb2 as evpb
from forge.tracker.v1 import task_pb2 as tpb
from forge.tracker.v1 import tracker_service_pb2 as pb
from forge.tracker.v1 import tracker_service_pb2_grpc as pbg
from .tasks import TaskMixin
from .extras import ExtrasMixin
from . import auth, db, members, outbox, perms

KEY_RE = re.compile(r"^[A-Z]{2,10}$")
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$")


def clean_repo(value, context):
    """'https://github.com/Owner/Repo.git' and 'Owner/Repo' both become 'Owner/Repo'. Empty means none."""
    v = (value or "").strip()
    for prefix in ("https://github.com/", "http://github.com/", "github.com/"):
        if v.lower().startswith(prefix):
            v = v[len(prefix):]
    v = v.removesuffix(".git").strip("/")
    if not v:
        return None
    if not REPO_RE.match(v):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "the repository must look like owner/name")
    return v
ROLE_TO_DB = {tpb.PROJECT_ROLE_MENTOR: "MENTOR", tpb.PROJECT_ROLE_DEVELOPER: "DEVELOPER"}
DB_TO_ROLE = {v: k for k, v in ROLE_TO_DB.items()}


def is_uuid(value) -> bool:
    try:
        uuid.UUID(value)
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def project_msg(conn, row) -> tpb.Project:
    return tpb.Project(
        id=str(row["id"]),
        key=row["key"],
        name=row["name"],
        description=row["description"] or "",
        github_repo=row["github_repo"] or "",
        lead_member_id=str(row["lead_member_id"]),
        lead=members.summary(conn, row["lead_member_id"]),
        status=row["status"].lower(),
    )


def member_added_event(conn, actor, corr, project, member_id, role):
    outbox.enqueue(
        conn,
        "project.member_added",
        evpb.ProjectMemberAdded(
            meta=outbox.meta("project.member_added", actor, corr, project_id=project["id"]),
            project_key=project["key"],
            member_id=str(member_id),
            role=DB_TO_ROLE[role],
        ),
    )


class TrackerService(ExtrasMixin,PipelineMixin,TaskMixin,pbg.TrackerServiceServicer):
    # Calls we have not written yet answer UNIMPLEMENTED automatically.

    def CreateProject(self, request, context):
        claims = auth.authenticate(context)
        if not claims.is_admin:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "admin only")
        key = request.key
        name = request.name.strip()
        if not KEY_RE.match(key):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "key must be 2 to 10 capital letters")
        if not name or len(name) > 150:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "name is required (max 150 characters)")
        if not is_uuid(request.lead_member_id):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "lead_member_id must be a UUID")
        corr = auth.correlation_id(context)

        with db.pool.connection() as conn:
            members.ensure_member(conn, request.lead_member_id, context)
            try:
                row = conn.execute(
                    """INSERT INTO projects (key, name, description, github_repo, lead_member_id)
                       VALUES (%s, %s, %s, %s, %s) RETURNING *""",
                    (key, name, request.description or None, clean_repo(request.github_repo, context),
                     request.lead_member_id),
                ).fetchone()
            except psycopg.errors.UniqueViolation as err:
                taken = "github_repo" in (err.diag.constraint_name or "")
                context.abort(
                    grpc.StatusCode.ALREADY_EXISTS,
                    "that GitHub repository is already linked to another project" if taken else "that project key is taken",
                )
            conn.execute(
                "INSERT INTO project_members (project_id, member_id, role) VALUES (%s, %s, 'MENTOR')",
                (row["id"], request.lead_member_id),
            )
            member_added_event(conn, claims.sub, corr, row, request.lead_member_id, "MENTOR")
            return project_msg(conn, row)

    def UpdateProject(self, request, context):
        claims = auth.authenticate(context)
        if not claims.is_admin:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "admin only")
        if not KEY_RE.match(request.project_key):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "a project key looks like CHK")
        mask = set(request.update_mask)
        if not mask or mask - {"name", "description", "github_repo"}:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "update_mask must list name, description and/or github_repo")

        values = {}
        if "name" in mask:
            name = request.name.strip()
            if not name or len(name) > 150:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "name is required (max 150 characters)")
            values["name"] = name
        if "description" in mask:
            if len(request.description) > 5000:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "description is too long")
            values["description"] = request.description or None
        if "github_repo" in mask:
            values["github_repo"] = clean_repo(request.github_repo, context)

        with db.pool.connection() as conn:
            project = conn.execute("SELECT id FROM projects WHERE key = %s FOR UPDATE", (request.project_key,)).fetchone()
            if project is None:
                context.abort(grpc.StatusCode.NOT_FOUND, "project not found")
            sets = ", ".join(f"{col} = %s" for col in values)  # the column names come from the fixed list above
            try:
                row = conn.execute(
                    f"UPDATE projects SET {sets} WHERE id = %s RETURNING *", [*values.values(), project["id"]]
                ).fetchone()
            except psycopg.errors.UniqueViolation:
                context.abort(grpc.StatusCode.ALREADY_EXISTS, "that GitHub repository is already linked to another project")
            return project_msg(conn, row)


    def ListProjects(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            if perms.sees_all(claims):
                rows = conn.execute("SELECT * FROM projects ORDER BY key").fetchall()
            else:
                rows = conn.execute(
                    """SELECT DISTINCT p.* FROM projects p
                       JOIN project_members pm ON pm.project_id = p.id
                       WHERE pm.member_id = %s ORDER BY p.key""",
                    (claims.sub,),
                ).fetchall()
            return pb.ListProjectsResponse(projects=[project_msg(conn, r) for r in rows])

    def AddProjectMember(self, request, context):
        claims = auth.authenticate(context)
        role = ROLE_TO_DB.get(request.role)
        if role is None:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "role must be MENTOR or DEVELOPER")
        if not is_uuid(request.member_id):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "member_id must be a UUID")
        corr = auth.correlation_id(context)

        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            perms.require_manage(conn, claims, project, context)
            members.ensure_member(conn, request.member_id, context)
            inserted = conn.execute(
                """INSERT INTO project_members (project_id, member_id, role)
                   VALUES (%s, %s, %s) ON CONFLICT DO NOTHING RETURNING id""",
                (project["id"], request.member_id, role),
            ).fetchone()
            if inserted:  # a repeat call changes nothing and publishes nothing
                member_added_event(conn, claims.sub, corr, project, request.member_id, role)
            return tpb.ProjectMember(
                project_id=str(project["id"]),
                member_id=request.member_id,
                member=members.summary(conn, request.member_id),
                role=request.role,
            )

    def RemoveProjectMember(self, request, context):
        claims = auth.authenticate(context)
        role = ROLE_TO_DB.get(request.role)
        if role is None or not is_uuid(request.member_id):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "member_id and role are required")
        corr = auth.correlation_id(context)

        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            perms.require_manage(conn, claims, project, context)
            if str(project["lead_member_id"]) == request.member_id and role == "MENTOR":
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "cannot remove the project lead")
            deleted = conn.execute(
                """DELETE FROM project_members
                   WHERE project_id = %s AND member_id = %s AND role = %s RETURNING id""",
                (project["id"], request.member_id, role),
            ).fetchone()
            if deleted:
                outbox.enqueue(
                    conn,
                    "project.member_removed",
                    evpb.ProjectMemberRemoved(
                        meta=outbox.meta("project.member_removed", claims.sub, corr,
                                         project_id=project["id"]),
                        project_key=project["key"],
                        member_id=request.member_id,
                        role=request.role,
                    ),
                )
            return pb.RecordResponse(recorded=bool(deleted))

    def ListProjectMembers(self, request, context):
        claims = auth.authenticate(context)
        with db.pool.connection() as conn:
            project = perms.get_project(conn, request.project_key, claims, context)
            rows = conn.execute(
                "SELECT member_id, role FROM project_members WHERE project_id = %s ORDER BY joined_at",
                (project["id"],),
            ).fetchall()
            return pb.ListProjectMembersResponse(
                members=[
                    tpb.ProjectMember(
                        project_id=str(project["id"]),
                        member_id=str(r["member_id"]),
                        member=members.summary(conn, r["member_id"]),
                        role=DB_TO_ROLE[r["role"]],
                    )
                    for r in rows
                ]
            )