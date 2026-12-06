import grpc

from forge.identity.v1 import identity_service_pb2 as ipb
from forge.identity.v1 import identity_service_pb2_grpc as igrpc
from forge.identity.v1 import member_pb2 as mpb

from . import config


def ensure_member(conn, member_id: str, context) -> None:
    """Make sure the member exists and is active. Uses the local cache first. Only on
    a cache miss does it ask Identity, and then it stores the answer."""
    row = conn.execute(
        "SELECT is_active FROM member_cache WHERE member_id = %s", (member_id,)
    ).fetchone()
    if row:
        if not row["is_active"]:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "member is deactivated")
        return

    try:
        with grpc.insecure_channel(config.IDENTITY_ADDR) as channel:
            m = igrpc.IdentityServiceStub(channel).GetMember(
                ipb.GetMemberRequest(member_id=member_id), timeout=3
            )
    except grpc.RpcError as err:
        if err.code() == grpc.StatusCode.NOT_FOUND:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "unknown member")
        context.abort(grpc.StatusCode.UNAVAILABLE, "cannot check that member right now")
    if not m.is_active:
        context.abort(grpc.StatusCode.FAILED_PRECONDITION, "member is deactivated")

    # Same version rule as always: only overwrite with a newer version.
    conn.execute(
        """INSERT INTO member_cache (member_id, full_name, avatar_url, is_active, version)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (member_id) DO UPDATE
           SET full_name = EXCLUDED.full_name, avatar_url = EXCLUDED.avatar_url,
               is_active = EXCLUDED.is_active, version = EXCLUDED.version, updated_at = now()
           WHERE member_cache.version < EXCLUDED.version""",
        (m.id, m.full_name, m.avatar_url or None, m.is_active, m.version),
    )


def summary(conn, member_id) -> mpb.MemberSummary:
    """The cached name and avatar for a member, as the contract's MemberSummary."""
    r = conn.execute("SELECT * FROM member_cache WHERE member_id = %s", (member_id,)).fetchone()
    if not r:
        return mpb.MemberSummary(id=str(member_id))
    return mpb.MemberSummary(
        id=str(r["member_id"]),
        full_name=r["full_name"],
        avatar_url=r["avatar_url"] or "",
        is_active=r["is_active"],
        version=r["version"],
    )
def store_summary(conn, s) -> None:
    """Write a member summary into the cache. The version rule: only a newer version wins."""
    conn.execute(
        """INSERT INTO member_cache (member_id, full_name, avatar_url, is_active, version)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (member_id) DO UPDATE
           SET full_name = EXCLUDED.full_name, avatar_url = EXCLUDED.avatar_url,
               is_active = EXCLUDED.is_active, version = EXCLUDED.version, updated_at = now()
           WHERE member_cache.version < EXCLUDED.version""",
        (s.id, s.full_name, s.avatar_url or None, s.is_active, s.version),
    )