"""规则引擎核心：拼设备限定查询 → 平台执行原 SPARQL → 判定 → 执行动作。

状态判定（对齐功能清单「业务规则」四态）：
  HIT          命中（ASK true / SELECT ≥1 行），执行动作
  MISS         查询成功但无结果
  INSUFFICIENT 证据不足（dataMissingPolicy=INSUFFICIENT 且绑定缺失）
  FAILED       执行失败（SPARQL/图谱不可用），不执行动作
"""
import re
import time

from src.platform_client import PlatformError
from src.action_executor import execute_actions


def now_ms():
    return int(time.time() * 1000)


def _quote_literal(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{text}"'


def _values_clause(var, iri):
    """VALUES ?var { <iri> } —— 设备限定（标准引擎生效）。"""
    return f"VALUES ?{var} {{ <{iri}> }} "


def _filter_clause(var, iri):
    """FILTER(?var = <iri>) —— 设备限定（联调平台 gStore 忽略 VALUES，实测需要）。"""
    return f"FILTER(?{var} = <{iri}>) "


def _bindings_clause(bindings):
    """显式绑定：IRI 形值走 <...>，其余按字面量。"""
    pairs = []
    for var, value in (bindings or {}).items():
        var = var.lstrip("?$")
        if isinstance(value, str) and value.startswith("http"):
            pairs.append(f"( <{value}> )")
        else:
            pairs.append(f"( {_quote_literal(value)} )")
    if not pairs:
        return ""
    return "VALUES (" + " ".join(f"?{v.lstrip('?$')}" for v in bindings) + ") { " + " ".join(pairs) + " } "


def expand_prefixes(sparql_text):
    """把 PREFIX 简写展开为全 IRI（模块侧前缀转换）。

    平台执行接口暂不接受 PREFIX 声明，这里在发送前展开：
      - 解析 `PREFIX xx: <iri>` 声明并移除该行；
      - 未声明前缀时 `gb:` 默认映射 `http://gbuilder.org/knowledge/`；
      - 只展开双引号字符串字面量之外的 prefixed name（gb:prop_volt → 全 IRI）；
      - 没有简写用法的查询原样返回（不改变语义）。
    """
    text = sparql_text.strip()
    prefixes = {"gb": "http://gbuilder.org/knowledge/"}
    changed = {"v": False}

    def _strip_decl(match):
        prefixes[match.group(1)] = match.group(2)
        changed["v"] = True
        return " "

    def _expand(match):
        base = prefixes.get(match.group(1))
        if base is None:
            return match.group(0)   # 未声明前缀，原样保留交给平台报错
        changed["v"] = True
        return "<" + base + match.group(2) + ">"

    parts = _STRING_RE.split(text)
    for i, part in enumerate(parts):
        if part.startswith('"'):
            continue                    # 字符串字面量不动
        part = _PREFIX_DECL_RE.sub(_strip_decl, part)
        parts[i] = _PREFIX_NAME_RE.sub(_expand, part)
    if not changed["v"]:
        return sparql_text.strip()      # 无简写用法：原样返回
    return "".join(parts).strip()


_PREFIX_DECL_RE = re.compile(
    r"PREFIX\s+([A-Za-z][\w-]*):\s*<([^>]+)>", re.IGNORECASE)
_PREFIX_NAME_RE = re.compile(
    r"(?<![\w-])([A-Za-z][\w-]*):([^\s<>\"',;()\[\]{}]+)")
_STRING_RE = re.compile(r'("(?:[^"\\]|\\.)*")')


def build_bound_query(sparql_text, device_var, device_iri, bindings=None):
    """原 SPARQL + 注入限定（不改写原语句）。

    设备限定注入两重保险：
      - FILTER(?var = <iri>)：联调平台 gStore 实测忽略 VALUES，FILTER 精确匹配才生效；
      - VALUES ?var { <iri> }：标准 SPARQL 引擎下进一步收紧。
    两者语义一致（同一设备），任何引擎下都正确。
    """
    query = expand_prefixes(sparql_text)
    clauses = ""
    if device_var and device_iri:
        var = device_var.lstrip("?$")
        clauses += _filter_clause(var, device_iri) + _values_clause(var, device_iri)
    if bindings:
        clauses += _bindings_clause(bindings)
    if not clauses:
        return query
    # 注入到第一个 '{' 之后
    idx = query.find("{")
    if idx < 0:
        return query + " " + clauses
    return query[: idx + 1] + " " + clauses + " " + query[idx + 1:]


def _is_ask_query(sparql_text):
    return bool(re.match(r"^\s*ASK\b", sparql_text, re.IGNORECASE))


class Engine:
    """规则引擎门面：绑定平台客户端与动作重试次数。"""

    def __init__(self, platform, max_attempts=1):
        self.platform = platform
        self.max_attempts = int(max_attempts or 1)

    def execute_check(self, rule, context):
        return execute_check(self.platform, rule, context,
                             max_attempts=self.max_attempts)


def execute_check(platform, rule, context, max_attempts=1):
    """执行一次检查，返回 check dict（可直接存 RuleStore）。

    context: {device_iri, device_name, trigger: {...}, bindings: {...}}
    """
    project_id = rule.get("project_id", "")
    graph_id = rule.get("graph_id", "")
    device_iri = context.get("device_iri") or ""
    trigger = context.get("trigger") or {}
    trigger_type = (trigger.get("type") if isinstance(trigger, dict) else None) or "MANUAL"

    check = {
        "check_id": context.get("check_id"),
        "rule_id": rule["rule_id"],
        "project_id": project_id,
        "graph_id": graph_id,
        "invoked_at_ms": now_ms(),
        "trigger": trigger,
        "status": "FAILED",
        "device_iri": device_iri,
        "entity_name": context.get("device_name") or "",
        "select_rows": [],
        "action_receipts": [],
        "message": "",
    }

    # 监控触发但缺少设备绑定：按数据缺失策略处理
    if trigger_type == "ATTRIBUTE_UPDATE" and not device_iri and not context.get("bindings"):
        policy = rule.get("data_missing_policy", "MISS")
        check["status"] = "INSUFFICIENT" if policy == "INSUFFICIENT" else "MISS"
        check["message"] = "attribute update without device binding"
        return check

    # 直接交给平台执行：原 SPARQL + VALUES 设备限定（图谱改为独立三元组存储后，
    # 属性谓词与数值类型由平台负责，gStore 端可直接做数值比较）。
    query = build_bound_query(
        rule.get("sparql_text", ""),
        rule.get("device_var", ""),
        device_iri,
        context.get("bindings"),
    )
    try:
        result = platform.execute_sparql(graph_id, query)
    except PlatformError as exc:
        check["status"] = "FAILED"
        check["message"] = f"sparql execution failed: {exc}"
        return check
    if result.get("truncated"):
        check["message"] += " (result truncated)"

    ask = result.get("ask")
    rows = result.get("rows") or []
    if ask is True:
        check["status"] = "HIT"
    elif ask is False:
        check["status"] = "MISS"
    elif rows:
        check["status"] = "HIT"
        check["select_rows"] = [{"bindings": dict(row)} for row in rows]
    else:
        check["status"] = "MISS"

    if check["status"] == "HIT":
        first = rows[0] if rows else {}
        check["action_receipts"] = execute_actions(
            platform, project_id, rule.get("actions"), first, max_attempts=max_attempts)
    return check
