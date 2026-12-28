#!/usr/bin/env python3
"""SPARQL 规则模块入口：gRPC 服务（默认 0.0.0.0:50054）。

用法（在模块根目录）：
  PYTHONPATH=. python app/rule_server.py [--config config.yaml]
"""
import argparse
import logging
import sys
import threading
from concurrent import futures
from pathlib import Path

# 允许从模块根目录导入 src/ 与 generated/
ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "generated")):
    sys.path.insert(0, _p)

import grpc  # noqa: E402

import sparql_rule_pb2_grpc as pb_grpc  # noqa: E402
from src.attribute_index import AttributeIndex  # noqa: E402
from src.check_queue import CheckQueue  # noqa: E402
from src.config import load_config  # noqa: E402
from src.platform_client import PlatformClient  # noqa: E402
from src.rule_engine import Engine  # noqa: E402
from src.rule_store import RuleStore  # noqa: E402
from src.sparql_servicer import SparqlRuleServicer  # noqa: E402
from src.watch_syncer import WatchSyncer  # noqa: E402


def build_components(config):
    store = RuleStore(config["storage"]["db_path"])
    index = AttributeIndex()
    index.rebuild(store.all_rules())

    platform = PlatformClient(
        base_url=config["platform"]["base_url"],
        token_env=config["platform"]["token_env"],
        scene_ids_env=config["platform"]["scene_ids_env"],
        timeout=float(config["platform"]["timeout_seconds"]),
    )
    engine = Engine(platform, max_attempts=config["executor"]["action_max_attempts"])
    queue = CheckQueue(engine, store,
                       workers=config["executor"]["workers"],
                       queue_capacity=config["executor"]["queue_capacity"])
    syncer = WatchSyncer(index, config["watch"])
    servicer = SparqlRuleServicer(store, index, engine, queue, syncer)
    return store, queue, syncer, servicer


def main():
    parser = argparse.ArgumentParser(description="SPARQL rule module server")
    parser.add_argument("--config", default="config.yaml")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("grpc").setLevel(logging.WARNING)

    config = load_config(args.config)
    store, queue, syncer, servicer = build_components(config)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_SparqlRuleServiceServicer_to_server(servicer, server)
    address = f"{config['server']['address']}:{config['server']['port']}"
    server.add_insecure_port(address)

    queue.start()
    syncer.start()
    servicer.start()
    server.start()
    logging.info("sfkg-sparql listening on %s", address)

    rest_server = None
    if config["rest"]["enabled"]:
        import uvicorn

        from src.rest_api import build_app
        rest_config = uvicorn.Config(
            build_app(servicer),
            host=config["rest"]["host"],
            port=int(config["rest"]["port"]),
            log_level="warning", access_log=False)
        rest_server = uvicorn.Server(rest_config)
        threading.Thread(target=rest_server.run, daemon=True,
                         name="sparql-rest").start()
        logging.info("rest api listening on %s:%s",
                     config["rest"]["host"], config["rest"]["port"])
    logging.info("platform: enabled=%s base_url=%s",
                 config["platform"]["enabled"], config["platform"]["base_url"])
    logging.info("watch sync: enabled=%s address=%s",
                 config["watch"]["enabled"], config["watch"]["address"])

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logging.info("shutting down")
    finally:
        if rest_server is not None:
            rest_server.should_exit = True
        servicer.stop()
        syncer.stop()
        queue.stop()
        server.stop(grace=5)
        store.close()


if __name__ == "__main__":
    main()
