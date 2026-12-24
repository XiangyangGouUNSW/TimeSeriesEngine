"""平台（本体平台/gBuilder）HTTP 客户端。

调用接口：
  - POST /internal/v1/graphs/{graphId}/queries/execute      （SPARQL 只读查询）
  - POST /internal/v1/projects/{pid}/actions/{aid}/invoke   （动作直接调用，平台发 webhook）
  - GET  /internal/v1/projects/{projectId}/actions/{actionId} （动作定义，本地发送兜底用）

响应解析做防御性处理：平台响应外层为 {"code":0,"msg":"","data":...}；
SPARQL 结果兼容 {rows:[...], truncated} 与标准 SPARQL JSON（head/results）。
"""
import json
import os
import time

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
        """执行只读 SPARQL，返回 {ask, rows, truncated}。

        平台约定（与 S 端 GraphApiClient 一致）：
          - language 必须小写 "sparql"，另带 operator 标识调用方；
          - 查询必须 SELECT 开头、只读、不能用 PREFIX（写全 IRI）。
        """
        url = f"{self._base}/graphs/{graph_id}/queries/execute"
        try:
            resp = requests.post(
                url, json={"language": "sparql", "operator": "sparql-rule",
                           "query": query},
                headers=self._headers(), timeout=self._timeout)
        except requests.RequestException as exc:
            raise PlatformError(f"platform unreachable: {exc}")
        payload = self._check_response(resp)
        data = payload.get("data") if isinstance(payload, dict) else None
        if data is None and isinstance(payload, dict):
            data = payload  # 假平台可能直接返回 data 内容
        return _parse_sparql_result(data)

    def invoke_action(self, project_id, action_id, body=None, entities=None):
        """直接调用平台动作（2026-12-24 新增接口），平台负责发 webhook 并返回回执。

        返回归一化回执 dict：
          {action_id, action_code, success, http_status, request_body_json,
           response_body, error, attempts, started_at_ms, ended_at_ms}
        """
        url = f"{self._base}/projects/{project_id}/actions/{action_id}/invoke"
        payload = {}
        if entities:
            payload["entities"] = entities
        if body is not None:
            payload["params"] = {"body": body}
        try:
            resp = requests.post(url, json=payload,
                                 headers=self._headers(), timeout=self._timeout)
        except requests.RequestException as exc:
            raise PlatformError(f"platform unreachable: {exc}")
        receipt = self._check_response(resp)
        if isinstance(receipt, dict):
            data = receipt.get("data") if "data" in receipt else receipt
        else:
            data = receipt
        if not isinstance(data, dict):
            raise PlatformError("action invoke returned malformed receipt")

        def _ts(value):
            if value is None:
                return int(time.time() * 1000)
            if isinstance(value, (int, float)):
                return int(value * 1000) if value < 10**12 else int(value)
            try:
                from datetime import datetime
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                return int(parsed.timestamp() * 1000)
            except ValueError:
                return int(time.time() * 1000)

        return {
            "action_id": data.get("actionId", action_id),
            "action_code": data.get("actionCode", ""),
            "success": data.get("status") == "success",
            "http_status": int(data.get("httpStatus") or 0),
            "request_body_json": json.dumps(data.get("requestBody") or {},
                                            ensure_ascii=False)[:4000],
            "response_body": (data.get("responseBody") or "")[:2000],
            "error": data.get("error") or "",
            "attempts": int(data.get("attempts") or 1),
            "started_at_ms": _ts(data.get("startedAt")),
            "ended_at_ms": _ts(data.get("endedAt")),
        }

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
