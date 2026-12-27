import logging
from concurrent import futures

import grpc
from grpc_reflection.v1alpha import reflection

from forge.tracker.v1 import tracker_service_pb2 as pb
from forge.tracker.v1 import tracker_service_pb2_grpc as pbg
from . import auth, config, db, events, migrate
from . import auth, config, db
from .service import TrackerService
from . import auth, config, db, events
from .botscopes import BotScopes

def serve() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    migrate.run()
    db.open_pool()
    auth.keys.refresh()  # fine if Identity is down: the file cache is used
    events.start()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10), interceptors=[BotScopes()])
    pbg.add_TrackerServiceServicer_to_server(TrackerService(), server)
    reflection.enable_server_reflection(
        (pb.DESCRIPTOR.services_by_name["TrackerService"].full_name, reflection.SERVICE_NAME),
        server,
    )
    server.add_insecure_port(config.GRPC_ADDR)
    server.start()
    logging.info("tracker listening on %s", config.GRPC_ADDR)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()