import grpc


def roles(conn, project_id, member_id) -> set:
    rows = conn.execute(
        "SELECT role FROM project_members WHERE project_id = %s AND member_id = %s",
        (project_id, member_id),
    ).fetchall()
    return {r["role"] for r in rows}


def get_project(conn, key: str, claims, context):
    """Load a project, if the caller may see it. Otherwise say 'not found', so nobody
    can find out which projects exist."""
    p = conn.execute("SELECT * FROM projects WHERE key = %s", (key,)).fetchone()
    if p is None or not (claims.is_admin or roles(conn, p["id"], claims.sub)):
        context.abort(grpc.StatusCode.NOT_FOUND, "project not found")
    return p


def require_manage(conn, claims, project, context) -> None:
    """Admins, or mentors of this project."""
    if claims.is_admin or "MENTOR" in roles(conn, project["id"], claims.sub):
        return
    context.abort(grpc.StatusCode.PERMISSION_DENIED, "mentors only")