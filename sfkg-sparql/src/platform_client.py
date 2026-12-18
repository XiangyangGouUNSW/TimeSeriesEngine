"""平台（本体平台/gBuilder）HTTP 客户端。

只调两个接口：
  - POST /internal/v1/graphs/{graphId}/queries/execute  （SPARQL 只读查询）
  - GET  /internal/v1/projects/{projectId}/actions/{actionId} （动作定义）

响应解析做防御性处理：平台响应外层为 {"code":0,"msg":"","data":...}；
SPARQL 结果兼容 {rows:[...], truncated} 与标准 SPARQL JSON（head/results）。
"""
import os

import requests


class PlatformError(Exception):
    """平台返回业务错误或网络失败。"""


def _normalize_value(value):
    """SPARQL JSON 绑定值（可能是 {type,value,...} 或裸值）→ python 值。"""
    if isinstance(value, dict):
        v = value.get("value")
        typ = value.get("type", "")
        if typ == "uri" or "datatype" in value:
            return v
        if typ in ("literal", "typed-literal"):
            return _coerce(v)
        return v
    return value


def _coerce(text):
    """字符串形式的数值/布尔 → 数值/布尔（用于 TypedValue 四类型）。"""
    if text is None:
        return None
    if text == "true":
        return True
    if text == "false":
        return False
    try:
        return int(text)
    except (TypeError, ValueError):
        pass
    try:
        return float(text)
    except (TypeError, ValueError):
        return text


def _parse_sparql_result(data):
    """归一化为 {ask: bool|None, rows: [{var: value}], truncated: bool}。"""
    if data is None:
        return {"ask": None, "rows": [], "truncated": False}
    truncated = bool(data.get("truncated", False))

    # ASK：{ask: true/false} 或 {result: true/false}（布尔结果）
    if "ask" in data:
        return {"ask": bool(data["ask"]), "rows": [], "truncated": truncated}
    if "result" in data and isinstance(data["result"], bool):
        return {"ask": data["result"], "rows": [], "truncated": truncated}

    # 直接行数组：{rows: [{var: value}, ...]}
    if isinstance(data.get("rows"), list):
        rows = []
        for row in data["rows"]:
            if isinstance(row, dict):
                rows.append({k: _normalize_value(v) for k, v in row.items()})
        return {"ask": None, "rows": rows, "truncated": truncated}

    # 标准 SPARQL JSON：{head:{vars:[...]}, results:{bindings:[...]}}
    bindings = (data.get("results") or {}).get("bindings")
    if isinstance(bindings, list):
        head_vars = (data.get("head") or {}).get("vars") or []
        rows = []
        for binding in bindings:
            row = {}
            for var in head_vars:
                if var in binding:
                    row[var] = _normalize_value(binding[var])
            rows.append(row)
        return {"ask": None, "rows": rows, "truncated": truncated}

    return {"ask": None, "rows": [], "truncated": truncated}


class PlatformClient:
    def __init__(self, base_url, token_env="SPARQL_PLATFORM_TOKEN",
                 scene_ids_env="SPARQL_PLATFORM_SCENE_IDS", timeout=5.0):
        self._base = (base_url or "").rstrip("/")
        self._token_env = token_env
        self._scene_ids_env = scene_ids_env
        self._timeout = timeout

    def _headers(self):
        headers = {"Content-Type": "application/json"}
        token = os.environ.get(self._token_env)
        if token:
            headers["Authorization"] = f"Bearer {token}"
        scene_ids = os.environ.get(self._scene_ids_env)
        if scene_ids:
            headers["X-Scene-Ids"] = scene_ids
        return headers

    @staticmethod
    def _check_response(resp):
        if resp.status_code >= 400:
            raise PlatformError(
                f"platform http {resp.status_code}: {resp.text[:200]}")
        try:
            payload = resp.json()
        except ValueError:
            raise PlatformError(f"platform returned non-JSON: {resp.text[:200]}")
        if isinstance(payload, dict) and payload.get("code") not in (None, 0):
            raise PlatformError(
                f"platform error code={payload.get('code')} msg={payload.get('msg')}")
        return payload

    def execute_sparql(self, graph_id, query):
        """执行只读 SPARQL，返回 {ask, rows, truncated}。"""
        url = f"{self._base}/graphs/{graph_id}/queries/execute"
        try:
            resp = requests.post(
                url, json={"language": "SPARQL", "query": query},
                headers=self._headers(), timeout=self._timeout)
        except requests.RequestException as exc:
            raise PlatformError(f"platform unreachable: {exc}")
        payload = self._check_response(resp)
        data = payload.get("data") if isinstance(payload, dict) else None
        if data is None and isinstance(payload, dict):
            data = payload  # 假平台可能直接返回 data 内容
        return _parse_sparql_result(data)

    def get_action(self, project_id, action_id):
        """读取动作定义 {name, code, method, url, queryParams, headers, body}。"""
        url = f"{self._base}/projects/{project_id}/actions/{action_id}"
        try:
            resp = requests.get(url, headers=self._headers(), timeout=self._timeout)
        except requests.RequestException as exc:
            raise PlatformError(f"platform unreachable: {exc}")
        payload = self._check_response(resp)
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            raise PlatformError(f"action {action_id} not found or malformed")
        return {
            "action_id": data.get("id", action_id),
            "name": data.get("name", ""),
            "code": data.get("code", ""),
            "description": data.get("description", ""),
            "method": (data.get("method") or "POST").upper(),
            "url": data.get("url", ""),
            "queryParams": data.get("queryParams") or {},
            "headers": data.get("headers") or {},
            "body": data.get("body"),
        }
