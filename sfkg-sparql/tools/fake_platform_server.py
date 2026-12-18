#!/usr/bin/env python3
"""假平台服务器（开发联调用）：rdflib 内存图谱执行 SPARQL + 动作定义。

实现平台接口子集：
  POST /internal/v1/graphs/{graphId}/queries/execute   SPARQL SELECT/ASK
  GET  /internal/v1/projects/{projectId}/actions/{actionId}
管理接口（测试/演示用）：
  POST /_admin/entities   {graphId, entities:[{iri, type, attributes:{propIri: value}}]}
  POST /_admin/actions    {projectId, actions:{actionId: 动作定义}}
  GET  /_admin/state      当前图谱内容

用法（在模块根目录）：
  PYTHONPATH=. python tools/fake_platform_server.py --port 8004
"""
import argparse
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rdflib import Graph, Literal, URIRef  # noqa: E402
from rdflib.namespace import RDF  # noqa: E402

GRAPHS = {}      # graph_id -> rdflib.Graph
ACTIONS = {}     # (project_id, action_id) -> action def
LOCK = threading.Lock()


def _to_python(value):
    return value.toPython() if hasattr(value, "toPython") else str(value)


def _query_with_cache_reset(graph, query):
    """执行查询；遇 pyparsing 缓存重放 bug（Param.postParse2）时清缓存重试一次。"""
    try:
        return graph.query(query)
    except TypeError as exc:
        if "postParse2" not in str(exc):
            raise
        try:
            import pyparsing
            pyparsing.ParserElement.resetCache()
        except Exception:
            pass
        return graph.query(query)


def execute_sparql(graph_id, query):
    with LOCK:
        graph = GRAPHS.get(graph_id)
        if graph is None:
            return {"code": 2000003, "msg": f"graph not found: {graph_id}", "data": None}
    result = _query_with_cache_reset(graph, query)
    if result.type == "ASK":
        return {"code": 0, "msg": "", "data": {"ask": bool(result)}}
    rows = []
    for row in result:
        rows.append({str(var): _to_python(value) for var, value in row.asdict().items()})
    return {"code": 0, "msg": "", "data": {"rows": rows, "truncated": False}}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self):
        path = urlparse(self.path).path
        if path.startswith("/_admin/state"):
            with LOCK:
                state = {gid: [(str(s), str(p), _to_python(o))
                               for s, p, o in graph]
                         for gid, graph in GRAPHS.items()}
            return self._send(200, state)
        parts = path.strip("/").split("/")
        # /internal/v1/projects/{pid}/actions/{aid}
        if len(parts) == 6 and parts[0:3] == ["internal", "v1", "projects"] and parts[4] == "actions":
            with LOCK:
                action = ACTIONS.get((parts[3], parts[5]))
            if action is None:
                return self._send(200, {"code": 2000003, "msg": "action not found", "data": None})
            return self._send(200, {"code": 0, "msg": "", "data": dict(action)})
        return self._send(404, {"code": 2000003, "msg": "not found", "data": None})

    def do_POST(self):
        path = urlparse(self.path).path
        payload = self._read_json()

        if path.startswith("/_admin/entities"):
            graph_id = payload.get("graphId")
            graph = Graph()
            for entity in payload.get("entities") or []:
                iri = URIRef(entity["iri"])
                graph.add((iri, RDF.type, URIRef(entity["type"])))
                for prop, value in (entity.get("attributes") or {}).items():
                    # 字符串值以 http(s):// 开头按 IRI 存储（枚举类属性），其余按字面量
                    if isinstance(value, str) and value.startswith(("http://", "https://")):
                        graph.add((iri, URIRef(prop), URIRef(value)))
                    else:
                        graph.add((iri, URIRef(prop), Literal(value)))
            with LOCK:
                GRAPHS[graph_id] = graph
            return self._send(200, {"code": 0, "msg": "",
                                    "data": {"entities": len(payload.get("entities") or [])}})

        if path.startswith("/_admin/actions"):
            project_id = payload.get("projectId")
            with LOCK:
                for action_id, action_def in (payload.get("actions") or {}).items():
                    ACTIONS[(project_id, action_id)] = action_def
            return self._send(200, {"code": 0, "msg": "",
                                    "data": {"actions": len(payload.get("actions") or {})}})

        parts = path.strip("/").split("/")
        # /internal/v1/graphs/{gid}/queries/execute
        if (len(parts) == 6 and parts[0:2] == ["internal", "v1"]
                and parts[2] == "graphs" and parts[3]
                and parts[4] == "queries" and parts[5] == "execute"):
            graph_id = parts[3]
            query = payload.get("query")
            if not query:
                return self._send(200, {"code": 2000006, "msg": "query required", "data": None})
            print("=== received query ===\n" + query + "\n=== end query ===", flush=True)
            try:
                result = execute_sparql(graph_id, query)
                return self._send(200, result)
            except Exception as exc:
                return self._send(200, {"code": 2000099, "msg": f"query error: {exc}",
                                        "data": None})
        return self._send(404, {"code": 2000003, "msg": "not found", "data": None})

    def log_message(self, fmt, *args):
        pass  # 静默访问日志


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8004)
    args = parser.parse_args()
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print(f"fake platform listening on 0.0.0.0:{args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
