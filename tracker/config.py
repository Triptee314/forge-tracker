import os


def env(key: str, default: str) -> str:
    return os.environ.get(key) or default


# 127.0.0.1 instead of localhost avoids the Windows IPv6 problem we hit with NATS.
DATABASE_URL = env("DATABASE_URL", "postgresql://forge:forge@127.0.0.1:5442/tracker")
IDENTITY_ADDR = env("IDENTITY_ADDR", "127.0.0.1:9001")
GRPC_ADDR = env("GRPC_ADDR", "[::]:9002")
KEY_CACHE = env("KEY_CACHE", "keycache.json")
NATS_URL = env("NATS_URL", "nats://127.0.0.1:4222")