import json
import re

import grpc

from forge.review.v1 import events_pb2 as revpb
from forge.tracker.v1 import events_pb2 as evpb
from forge.tracker.v1 import tracker_service_pb2 as pb

from . import auth, db, outbox, perms
from .tasks import ABORT, TASK_KEY_RE, add_timeline, emit, load, record_state_change, task_key_of, task_msg

# Finds things like CHK-142 inside a PR title or a branch name such as chk-142-fix-login
KEY_IN_TEXT = re.compile(r"(?<![A-Za-z0-9])([A-Za-z]{2,10})-([0-9]{1,9})(?![A-Za-z0-9])")


def candidate_keys(*texts):
    found = []
    for text in texts:
        for m in KEY_IN_TEXT.finditer(text or ""):
            key = f"{m.group(1).upper()}-{int(m.group(2))}"
            if key not in found:
                found.append(key)
    return found


def normalize_repo(value) -> str:
    """'https://github.com/Demo-Org/Chakra.git' and 'demo-org/chakra' compare as equal."""
    v = (value or "").strip().lower()
    for prefix in ("https://github.com/", "http://github.com/", "github.com/"):
        if v.startswith(prefix):
            v = v[len(prefix):]
    return v.removesuffix(".git").strip("/")


def require_pipeline(claims, context) -> None:
    """Only the GitHub integration (a bot with the pipeline:write scope) may record pipeline facts."""
    if not (claims.is_bot and "pipeline:write" in claims.scopes):
        context.abort(ABORT.PERMISSION_DENIED, "pipeline access only")


def https_or_none(url, context, what):
    if not url:
        return None
    if not url.startswith("https://") or len(url) > 500:
        context.abort(ABORT.INVALID_ARGUMENT, f"{what} must be an https link (max 500 characters)")
    return url


def find_task(conn, task_key, lock=False):
    """Find a task by key WITHOUT a membership check: the caller is the trusted pipeline bot."""
    m = TASK_KEY_RE.match(task_key or "")
    if not m:
        return None, None
    row = conn.execute(
        """SELECT t.*, p.key AS pkey, p.github_repo FROM tasks t
           JOIN projects p ON p.id = t.project_id
           WHERE p.key = %s AND t.number = %s""" + (" FOR UPDATE OF t" if lock else ""),
        (m.group(1), int(m.group(2))),
    ).fetchone()
    if row is None:
        return None, None
    return {"id": row["project_id"], "key": row["pkey"], "github_repo": row["github_repo"]}, row


def timeline(conn, task_id, actor, kind, payload, link) -> None:
    conn.execute(
        """INSERT INTO timeline_events (task_id, actor_id, kind, payload, link_url)
           VALUES (%s, %s, %s, %s::jsonb, %s)""",
        (task_id, actor, kind, json.dumps(payload), link),
    )


class PipelineMixin:
    def RecordPullRequest(self, request, context):
        claims = auth.authenticate(context)
        require_pipeline(claims, context)
        repo = normalize_repo(request.repo)
        if not repo or request.pr_number < 1:
            context.abort(ABORT.INVALID_ARGUMENT, "repo and pr_number are required")
        url = https_or_none(request.url, context, "url")
        if not url:
            context.abort(ABORT.INVALID_ARGUMENT, "url is required")

        with db.pool.connection() as conn:
            # The task key may be in the title or the branch name. Take the first that is a real task of this repo.
            for key in candidate_keys(request.title, request.branch):
                project, task = find_task(conn, key, lock=True)
                if task is None or normalize_repo(project["github_repo"]) != repo:
                    continue
                existing = conn.execute(
                    "SELECT task_id FROM pull_requests WHERE repo = %s AND pr_number = %s FOR UPDATE",
                    (repo, request.pr_number),
                ).fetchone()
                if existing and existing["task_id"] == task["id"]:   # a repeat: nothing new to say
                    conn.execute("UPDATE pull_requests SET url = %s WHERE repo = %s AND pr_number = %s",
                                 (url, repo, request.pr_number))
                    return pb.RecordResponse(recorded=True)
                conn.execute(
                    """INSERT INTO pull_requests (task_id, repo, pr_number, url) VALUES (%s, %s, %s, %s)
                       ON CONFLICT (repo, pr_number) DO UPDATE SET task_id = EXCLUDED.task_id, url = EXCLUDED.url""",
                    (task["id"], repo, request.pr_number, url),
                )
                timeline(conn, task["id"], claims.sub, "pr_linked",
                         {"repo": repo, "pr": request.pr_number, "title": request.title[:200]}, url)
                return pb.RecordResponse(recorded=True)
        return pb.RecordResponse(recorded=False)   # not about any task of ours: fine

    def RecordCiResult(self, request, context):
        claims = auth.authenticate(context)
        require_pipeline(claims, context)
        corr = auth.correlation_id(context)
        if request.conclusion == 0:
            context.abort(ABORT.INVALID_ARGUMENT, "conclusion is required")
        conclusion = revpb.CiConclusion.Name(request.conclusion).removeprefix("CI_CONCLUSION_")
        run_url = https_or_none(request.run_url, context, "run_url")

        with db.pool.connection() as conn:
            project, task = find_task(conn, request.task_key, lock=True)
            if task is None or normalize_repo(project["github_repo"]) != normalize_repo(request.repo):
                return pb.RecordResponse(recorded=False)
            pr = conn.execute(
                "SELECT id FROM pull_requests WHERE task_id = %s AND repo = %s AND pr_number = %s",
                (task["id"], normalize_repo(request.repo), request.pr_number),
            ).fetchone()
            if pr is None:
                return pb.RecordResponse(recorded=False)   # CI for a PR we never linked
            if run_url and conn.execute(
                """SELECT 1 FROM timeline_events WHERE task_id = %s AND kind = 'ci_result'
                   AND link_url = %s AND payload->>'conclusion' = %s""",
                (task["id"], run_url, conclusion),
            ).fetchone():
                return pb.RecordResponse(recorded=True)    # GitHub redelivered the same result

            conn.execute("UPDATE pull_requests SET ci_status = %s WHERE id = %s", (conclusion, pr["id"]))
            key = task_key_of(project, task)
            timeline(conn, task["id"], claims.sub, "ci_result",
                     {"conclusion": conclusion, "summary": request.summary[:2000], "pr": request.pr_number}, run_url)
            emit(conn, "review.ci_completed", revpb.CiCompleted(
                meta=outbox.meta("review.ci_completed", claims.sub, corr, project["id"], task["id"]),
                task_key=key, conclusion=request.conclusion, run_url=run_url or "",
            ))
            return pb.RecordResponse(recorded=True)

    def RecordAgentReview(self, request, context):
        claims = auth.authenticate(context)
        require_pipeline(claims, context)
        corr = auth.correlation_id(context)
        if request.notes_count < 0 or len(request.summary) > 10000:
            context.abort(ABORT.INVALID_ARGUMENT, "invalid notes_count or summary too long")
        review_url = https_or_none(request.review_url, context, "review_url")

        with db.pool.connection() as conn:
            project, task = find_task(conn, request.task_key, lock=True)
            if task is None or normalize_repo(project["github_repo"]) != normalize_repo(request.repo):
                return pb.RecordResponse(recorded=False)
            if review_url and conn.execute(
                "SELECT 1 FROM timeline_events WHERE task_id = %s AND kind = 'agent_review' AND link_url = %s",
                (task["id"], review_url),
            ).fetchone():
                return pb.RecordResponse(recorded=True)

            key = task_key_of(project, task)
            timeline(conn, task["id"], claims.sub, "agent_review",
                     {"summary": request.summary, "notes_count": request.notes_count, "pr": request.pr_number},
                     review_url)
            emit(conn, "review.agent_completed", revpb.AgentReviewCompleted(
                meta=outbox.meta("review.agent_completed", claims.sub, corr, project["id"], task["id"]),
                task_key=key, notes_count=request.notes_count, review_url=review_url or "",
            ))
            return pb.RecordResponse(recorded=True)

    def GetAcceptanceCriteria(self, request, context):
        claims = auth.authenticate(context)
        require_pipeline(claims, context)
        with db.pool.connection() as conn:
            project, task = find_task(conn, request.task_key)
            if task is None:
                context.abort(ABORT.NOT_FOUND, "task not found")
            return pb.GetAcceptanceCriteriaResponse(
                task_key=task_key_of(project, task),
                title=task["title"],
                acceptance_criteria=task["acceptance_criteria"] or "",
            )

    def ApproveTask(self, request, context):
        claims = auth.authenticate(context)
        corr = auth.correlation_id(context)
        if claims.is_bot:
            context.abort(ABORT.PERMISSION_DENIED, "agents cannot approve tasks")
        with db.pool.connection() as conn:
            project, row = load(conn, request.task_key, claims, context, lock=True)
            perms.require_manage(conn, claims, project, context)
            if row["state"] != "IN_REVIEW":
                context.abort(ABORT.FAILED_PRECONDITION, "only tasks in review can be approved")
            new_row = conn.execute(
                "UPDATE tasks SET state = 'DONE', updated_at = now() WHERE id = %s RETURNING *", (row["id"],)
            ).fetchone()
            key = task_key_of(project, row)
            add_timeline(conn, row["id"], claims.sub, "approved", {"by": claims.sub}, key)
            record_state_change(conn, project, new_row, claims.sub, corr, "IN_REVIEW", "DONE")
            emit(conn, "task.approved", evpb.TaskApproved(
                meta=outbox.meta("task.approved", claims.sub, corr, project["id"], row["id"]),
                task_key=key, approved_by=claims.sub,
            ))
            return task_msg(conn, new_row, project)