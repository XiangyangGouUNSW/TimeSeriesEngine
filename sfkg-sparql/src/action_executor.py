"""动作执行：取平台动作定义 → 按 paramBindings 填值 → 发 webhook → 回执。

沿用平台动作约定：
  - headers 里的 Content-Type 决定 body 编码（JSON / 表单 / text）
  - 动作定义键、规则填值：未绑定的键按动作里配置的值发送
  - 绑定展开后必须保持单层键值
"""
import json
import time
import urllib.parse

import requests


def now_ms():
    return int(time.time() * 1000)


def _content_type(headers):
    for key, value in (headers or {}).items():
        if key.lower() == "content-type":
            return (value or "").lower()
    return "application/json"


def fill_body(action_def_body, param_bindings, row_bindings):
    """按绑定关系把查询结果填进动作 body（副本，不改动作定义）。

    param_bindings: {动作body字段: SPARQL变量名}
    row_bindings:   {SPARQL变量名: 值}
    """
    body = action_def_body
    if isinstance(body, dict):
        body = dict(body)
        for field, var in (param_bindings or {}).items():
            if var in (row_bindings or {}):
                body[field] = row_bindings[var]
        return body
    return body  # 字符串/表单体不填充（v0 只支持 JSON 对象体）


def send_action(action_def, body, max_attempts=1, timeout=5.0):
    """发送 webhook，返回 {success, http_status, response_body, error, attempts}。"""
    method = (action_def.get("method") or "POST").upper()
    url = action_def.get("url") or ""
    headers = dict(action_def.get("headers") or {})
    params = action_def.get("queryParams") or {}
    ctype = _content_type(headers)

    last_error = None
    for attempt in range(1, max(1, int(max_attempts or 1)) + 1):
        try:
            if ctype == "application/json":
                resp = requests.request(method, url, params=params,
                                        headers=headers, json=body,
                                        timeout=timeout)
            elif ctype == "application/x-www-form-urlencoded":
                if not isinstance(body, dict):
                    raise ValueError("form body must be a flat dict")
                resp = requests.request(method, url, params=params,
                                        headers=headers,
                                        data=urllib.parse.urlencode(body),
                                        timeout=timeout)
            elif ctype == "text/plain":
                if not isinstance(body, str):
                    raise ValueError("text body must be a string")
                resp = requests.request(method, url, params=params,
                                        headers=headers, data=body.encode("utf-8"),
                                        timeout=timeout)
            else:
                raise ValueError(f"unsupported Content-Type: {ctype}")
            return {
                "success": resp.status_code < 400,
                "http_status": resp.status_code,
                "response_body": (resp.text or "")[:2000],
                "error": "" if resp.status_code < 400 else f"http {resp.status_code}",
                "attempts": attempt,
            }
        except (requests.RequestException, ValueError) as exc:
            last_error = str(exc)[:500]
    return {
        "success": False,
        "http_status": 0,
        "response_body": "",
        "error": last_error or "unknown",
        "attempts": int(max_attempts or 1),
    }


def execute_actions(platform, project_id, actions, row_bindings, max_attempts=1):
    """规则命中后按绑定顺序执行动作，返回 ActionReceipt 列表。

    首选平台「动作直接调用」接口（2026-12-24 新增，平台发 webhook、回执统一落库）；
    平台没有该接口（旧部署）时回退到本地取定义 + 自己发 HTTP。

    actions: [{action_id, param_bindings: {field: var}}]
    row_bindings: SELECT 首行的变量绑定 {var: value}
    """
    receipts = []
    for binding in actions or []:
        action_id = binding.get("action_id")
        receipt = {
            "action_id": action_id or "",
            "action_code": "",
            "success": False,
            "http_status": 0,
            "request_body_json": "",
            "response_body": "",
            "error": "",
            "attempts": 0,
            "started_at_ms": now_ms(),
            "ended_at_ms": now_ms(),
        }
        # 平台 invoke 只传绑定的字段（params.body 深度合并进动作模板 body）
        body = {
            field: row_bindings[var]
            for field, var in (binding.get("param_bindings") or {}).items()
            if var in (row_bindings or {})
        } or None
        try:
            result = platform.invoke_action(project_id, action_id, body=body)
            receipt.update(result)
            receipt["ended_at_ms"] = now_ms()
        except Exception:
            receipt = _execute_local_fallback(
                platform, project_id, binding, row_bindings, receipt,
                max_attempts=max_attempts)
        receipts.append(receipt)
    return receipts


def _execute_local_fallback(platform, project_id, binding, row_bindings,
                            receipt, max_attempts=1):
    """平台无 invoke 接口（旧部署）时的兜底：取动作定义 + 本地发 HTTP。"""
    action_id = binding.get("action_id")
    try:
        action_def = platform.get_action(project_id, action_id)
        receipt["action_code"] = action_def.get("code", "")
        body = fill_body(action_def.get("body"),
                         binding.get("param_bindings"), row_bindings)
        result = send_action(action_def, body, max_attempts=max_attempts)
        receipt.update({
            "success": result["success"],
            "http_status": result["http_status"],
            "response_body": result["response_body"],
            "error": result["error"],
            "attempts": result["attempts"],
        })
        receipt["request_body_json"] = json.dumps(body, ensure_ascii=False)[:4000]
    except Exception as exc:
        receipt["error"] = f"action execution failed: {exc}"[:500]
    receipt["ended_at_ms"] = now_ms()
    return receipt
