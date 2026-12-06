import json
import logging
import pathlib
import threading
import time
import uuid
from dataclasses import dataclass, field

import grpc
import jwt

from forge.identity.v1 import identity_service_pb2 as ipb
from forge.identity.v1 import identity_service_pb2_grpc as igrpc

from . import config

log = logging.getLogger("tracker.auth")


@dataclass
class Claims:
    sub: str
    is_admin: bool = False
    is_bot: bool = False
    scopes: list = field(default_factory=list)


class KeyCache:
    """Identity's public keys. Kept in memory and in a file, so Tracker can verify
    tokens even when Identity is down, including right after a restart."""

    def __init__(self, path: str):
        self._path = pathlib.Path(path)
        self._keys: dict[str, str] = {}
        self._lock = threading.Lock()
        self._last_fetch = 0.0
        try:
            self._keys = json.loads(self._path.read_text())
        except (OSError, ValueError):
            pass

    def refresh(self) -> bool:
        with self._lock:
            if time.time() - self._last_fetch < 5:  # at most one fetch every 5 seconds
                return False
            self._last_fetch = time.time()
        try:
            with grpc.insecure_channel(config.IDENTITY_ADDR) as channel:
                resp = igrpc.IdentityServiceStub(channel).GetSigningKeys(
                    ipb.GetSigningKeysRequest(), timeout=3
                )
        except grpc.RpcError as err:
            log.warning("could not fetch signing keys: %s", err.code())
            return False
        keys = {k.kid: k.public_key_pem for k in resp.keys}
        with self._lock:
            self._keys = keys
            try:
                self._path.write_text(json.dumps(keys))
            except OSError:
                log.warning("could not save key cache")
        return True

    def get(self, kid: str):
        pem = self._keys.get(kid)
        if pem is None and self.refresh():  # unknown key id: maybe Identity rotated keys
            pem = self._keys.get(kid)
        return pem


keys = KeyCache(config.KEY_CACHE)


def verify(raw: str) -> Claims:
    kid = jwt.get_unverified_header(raw).get("kid", "")
    pem = keys.get(kid)
    if pem is None:
        raise ValueError("unknown signing key")
    c = jwt.decode(raw, pem, algorithms=["RS256"], options={"require": ["exp", "sub"]})
    return Claims(
        sub=c["sub"],
        is_admin=bool(c.get("is_admin")),
        is_bot=bool(c.get("is_bot")),
        scopes=c.get("scopes") or [],
    )


def authenticate(context) -> Claims:
    """Read the token from the request headers. Stops the call if it is missing or bad."""
    md = dict(context.invocation_metadata())
    raw = md.get("authorization", "")
    if raw.lower().startswith("bearer "):
        raw = raw[7:]
    try:
        return verify(raw)
    except Exception:
        context.abort(grpc.StatusCode.UNAUTHENTICATED, "sign in required")


def correlation_id(context) -> str:
    """The id that follows one action across services. Made here if the caller sent none."""
    return dict(context.invocation_metadata()).get("x-correlation-id") or str(uuid.uuid4())