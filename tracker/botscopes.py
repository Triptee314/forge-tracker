import grpc

from . import auth

# What each kind of agent token may call. For a bot, any call not listed here is refused.
BOT_RPC_SCOPES = {
    "ListProjects": "tasks:read",
    "ListTasks": "tasks:read",
    "GetTask": "tasks:read",
    "SearchTasks": "tasks:read",
    "ListProjectMembers": "tasks:read",
    "AddComment": "comments:write",
    "RecordPullRequest": "pipeline:write",
    "RecordCiResult": "pipeline:write",
    "RecordAgentReview": "pipeline:write",
    "GetAcceptanceCriteria": "pipeline:write",
    "GetTaskExtras": "tasks:read",
    "ListMilestones": "tasks:read",
}


def _refuse(message: str):
    def behavior(request, context):
        context.abort(grpc.StatusCode.PERMISSION_DENIED, message)

    return grpc.unary_unary_rpc_method_handler(behavior)


class BotScopes(grpc.ServerInterceptor):
    """Runs before every call. If the caller is an agent, it may only do what its token's scopes allow."""

    def intercept_service(self, continuation, handler_call_details):
        handler = continuation(handler_call_details)
        if handler is None:
            return handler
        metadata = dict(handler_call_details.invocation_metadata or [])
        raw = metadata.get("authorization", "")
        if raw.lower().startswith("bearer "):
            raw = raw[7:]
        if not raw:
            return handler  # no token: the call itself answers UNAUTHENTICATED
        try:
            claims = auth.verify(raw)
        except Exception:
            return handler  # a bad token is also answered by the call itself
        if not claims.is_bot:
            return handler  # people are governed by project roles, not by this list
        method = handler_call_details.method.rsplit("/", 1)[-1]
        needed = BOT_RPC_SCOPES.get(method)
        if needed is None or needed not in claims.scopes:
            return _refuse("this agent is not allowed to do that")
        return handler