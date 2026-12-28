"""REST 接口层：浏览器前端调用入口（JSON over HTTP，FastAPI）。

与 gRPC 服务并存：gRPC 给写图谱侧/Agent/机器，REST 给前端。
响应外壳与平台/S 端一致：{"code": 0, "msg": "", "data": ...}；
code=0 成功，非 0 为业务错误（msg 供展示），资源不存在返回 HTTP 404。
"""
import logging

import sparql_rule_pb2 as pb
from fastapi import FastAPI
from fastapi.responses import JSONResponse

LOG = logging.getLogger("sparql.rest")

_MODES = {"MANUAL": pb.RULE_MODE_MANUAL,
          "MONITOR": pb.RULE_MODE_MONITOR,
          "BOTH": pb.RULE_MODE_BOTH}
_MODE_NAMES = {v: k for k, v in _MODES.items()}
_POLICIES = {"MISS": pb.DATA_MISSING_POLICY_MISS,
             "INSUFFICIENT": pb.DATA_MISSING_POLICY_INSUFFICIENT}
_POLICY_NAMES = {v: k for k, v in _POLICIES.items()}
_STATUSES = {"HIT": pb.CHECK_STATUS_HIT,
             "MISS": pb.CHECK_STATUS_MISS,
             "INSUFFICIENT": pb.CHECK_STATUS_INSUFFICIENT,
             "FAILED": pb.CHECK_STATUS_FAILED}
_STATUS_NAMES = {v: k for k, v in _STATUSES.items()}
_TRIGGER_NAMES = {pb.CheckTrigger.TRIGGER_TYPE_MANUAL: "MANUAL",
                  pb.CheckTrigger.TRIGGER_TYPE_ATTRIBUTE_UPDATE: "ATTRIBUTE_UPDATE",
                  pb.CheckTrigger.TRIGGER_TYPE_SCHEDULED: "SCHEDULED",
                  pb.CheckTrigger.TRIGGER_TYPE_ENTITY_UPDATE: "ENTITY_UPDATE",
                  pb.CheckTrigger.TRIGGER_TYPE_RELATION_UPDATE: "RELATION_UPDATE"}
_SOURCES = {"TIMESERIES_SYNC": pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC,
            "MANUAL_EDIT": pb.ATTRIBUTE_UPDATE_SOURCE_MANUAL_EDIT}


def ok(data):
    return {"code": 0, "msg": "", "data": data}


# 业务错误码（3 开头六位段，按《时序系统接口规范》登记：3005xxx 为 SPARQL 规则模块）
CODE_GENERAL = 3005001
CODE_INVALID_PARAM = 3005002
CODE_RULE_NOT_FOUND = 3005003
CODE_CHECK_NOT_FOUND = 3005004


def fail(message, http_status=200, code=CODE_GENERAL):
    return JSONResponse(status_code=http_status,
                        content={"code": code, "msg": message, "data": None})


# ── dict ↔ proto 转换 ────────────────────────────────────────

def _rule_config_from_dict(cfg: dict) -> pb.RuleConfig:
    out = pb.RuleConfig()
    out.project_id = cfg.get("projectId") or ""
    out.graph_id = cfg.get("graphId") or ""
    out.ontology_version_id = cfg.get("ontologyVersionId") or ""
    out.name = cfg.get("name") or ""
    out.description = cfg.get("description") or ""
    out.sparql_text = cfg.get("sparqlText") or ""
    out.device_var = cfg.get("deviceVar") or ""
    for attr in cfg.get("triggerAttributes") or []:
        item = out.trigger_attributes.add()
        item.property_iri = attr.get("propertyIri") or ""
        item.class_iri = attr.get("classIri") or ""
    for action in cfg.get("actions") or []:
        item = out.actions.add()
        item.action_id = action.get("actionId") or ""
        for field, var in (action.get("paramBindings") or {}).items():
            item.param_bindings[field] = str(var)
    out.mode = _MODES.get(str(cfg.get("mode") or "BOTH").upper(), pb.RULE_MODE_BOTH)
    out.data_missing_policy = _POLICIES.get(
        str(cfg.get("dataMissingPolicy") or "MISS").upper(),
        pb.DATA_MISSING_POLICY_MISS)
    out.min_interval_ms = int(cfg.get("minIntervalMs") or 0)
    out.enabled = bool(cfg.get("enabled", True))
    out.schedule_interval_ms = int(cfg.get("scheduleIntervalMs") or 0)
    for entity_type in cfg.get("triggerEntities") or []:
        out.trigger_entities.append(str(entity_type))
    for relation_iri in cfg.get("triggerRelations") or []:
        out.trigger_relations.append(str(relation_iri))
    return out


def _rule_config_to_dict(cfg: pb.RuleConfig) -> dict:
    return {
        "projectId": cfg.project_id,
        "graphId": cfg.graph_id,
        "ontologyVersionId": cfg.ontology_version_id,
        "name": cfg.name,
        "description": cfg.description,
        "sparqlText": cfg.sparql_text,
        "deviceVar": cfg.device_var,
        "triggerAttributes": [
            {"propertyIri": a.property_iri, "classIri": a.class_iri}
            for a in cfg.trigger_attributes],
        "actions": [
            {"actionId": a.action_id, "paramBindings": dict(a.param_bindings)}
            for a in cfg.actions],
        "mode": _MODE_NAMES.get(cfg.mode, "BOTH"),
        "dataMissingPolicy": _POLICY_NAMES.get(cfg.data_missing_policy, "MISS"),
        "minIntervalMs": cfg.min_interval_ms,
        "enabled": cfg.enabled,
        "scheduleIntervalMs": cfg.schedule_interval_ms,
        "triggerEntities": list(cfg.trigger_entities),
        "triggerRelations": list(cfg.trigger_relations),
    }


def _value_from_dict(value):
    if value is None:
        return None
    tv = pb.TypedValue()
    if isinstance(value, bool):
        tv.bool_value = value
    elif isinstance(value, int):
        tv.int64_value = value
    elif isinstance(value, float):
        tv.double_value = value
    else:
        tv.string_value = str(value)
    return tv


def _value_to_dict(value: pb.TypedValue):
    kind = value.WhichOneof("kind")
    return getattr(value, kind) if kind else None


def _check_to_dict(check: pb.CheckRecord) -> dict:
    return {
        "checkId": check.check_id,
        "ruleId": check.rule_id,
        "projectId": check.project_id,
        "graphId": check.graph_id,
        "invokedAtMs": check.invoked_at_ms,
        "trigger": {"type": _TRIGGER_NAMES.get(check.trigger.type, "MANUAL"),
                    "note": check.trigger.note},
        "status": _STATUS_NAMES.get(check.status, "FAILED"),
        "deviceIri": check.device_iri,
        "entityName": check.entity_name,
        "selectRows": [
            {"bindings": {k: _value_to_dict(v) for k, v in row.bindings.items()}}
            for row in check.select_rows],
        "actionReceipts": [
            {"actionId": r.action_id, "actionCode": r.action_code,
             "success": r.success, "httpStatus": r.http_status,
             "requestBodyJson": r.request_body_json,
             "responseBody": r.response_body, "error": r.error,
             "attempts": r.attempts, "startedAtMs": r.started_at_ms,
             "endedAtMs": r.ended_at_ms}
            for r in check.action_receipts],
        "message": check.message,
    }


# ── 应用构建 ─────────────────────────────────────────────────

def build_app(servicer) -> FastAPI:
    """servicer: SparqlRuleServicer 实例；REST 层在进程内直接调用，不走 gRPC 转发。"""
    app = FastAPI(title="SPARQL 规则模块 REST 接口",
                  docs_url=None, redoc_url=None)

    @app.post("/rules")
    def register(payload: dict):
        req = pb.RegisterRuleRequest(
            config=_rule_config_from_dict(payload.get("config") or {}),
            extract_from_query=bool(payload.get("extractFromQuery")))
        resp = servicer.RegisterRule(req, None)
        if not resp.success:
            return fail(resp.message, code=CODE_INVALID_PARAM)
        return ok({"ruleId": resp.rule_id,
                   "extractedDeviceVar": list(resp.extracted_device_var),
                   "extractedAttributes": [
                       {"graphId": a.graph_id, "propertyIri": a.property_iri}
                       for a in resp.extracted_attributes]})

    @app.put("/rules/{rule_id}")
    def update(rule_id: str, payload: dict):
        req = pb.UpdateRuleRequest(
            rule_id=rule_id,
            config=_rule_config_from_dict(payload.get("config") or {}))
        resp = servicer.UpdateRule(req, None)
        if not resp.success:
            code = (CODE_RULE_NOT_FOUND
                    if resp.message.startswith("rule not found")
                    else CODE_INVALID_PARAM)
            return fail(resp.message, code=code)
        return ok(None)

    @app.delete("/rules/{rule_id}")
    def delete(rule_id: str):
        resp = servicer.DeleteRule(pb.DeleteRuleRequest(rule_id=rule_id), None)
        if not resp.success:
            return fail(resp.message, code=CODE_RULE_NOT_FOUND)
        return ok(None)

    @app.get("/rules")
    def list_rules(project_id: str = "", graph_id: str = "",
                   enabled: bool | None = None, keyword: str = ""):
        req = pb.ListRulesRequest(project_id=project_id, graph_id=graph_id,
                                  keyword=keyword)
        if enabled is not None:
            req.enabled = enabled
        resp = servicer.ListRules(req, None)
        items = [{
            "ruleId": r.rule_id, "projectId": r.project_id,
            "graphId": r.graph_id, "name": r.name,
            "description": r.description,
            "triggerAttributeCount": r.trigger_attribute_count,
            "actionCount": r.action_count,
            "mode": _MODE_NAMES.get(r.mode, "BOTH"),
            "enabled": r.enabled, "updatedAtMs": r.updated_at_ms,
            "scheduleIntervalMs": r.schedule_interval_ms,
        } for r in resp.rules]
        return ok(items)

    @app.get("/rules/{rule_id}")
    def get_rule(rule_id: str):
        resp = servicer.GetRule(pb.GetRuleRequest(rule_id=rule_id), None)
        if not resp.rule_id:
            return fail(f"rule not found: {rule_id}",
                        http_status=404, code=CODE_RULE_NOT_FOUND)
        return ok({"ruleId": resp.rule_id,
                   "createdAtMs": resp.created_at_ms,
                   "updatedAtMs": resp.updated_at_ms,
                   "config": _rule_config_to_dict(resp.config)})

    @app.post("/rules/{rule_id}/invoke")
    def invoke(rule_id: str, payload: dict | None = None):
        payload = payload or {}
        req = pb.InvokeRuleRequest(
            rule_id=rule_id,
            project_id=payload.get("projectId") or "",
            device_iri=payload.get("deviceIri") or "",
            device_name=payload.get("deviceName") or "",
            trigger_note=payload.get("triggerNote") or "")
        for key, val in (payload.get("bindings") or {}).items():
            req.bindings[key] = str(val)
        resp = servicer.InvokeRule(req, None)
        return ok(_check_to_dict(resp.check))

    @app.post("/attributes/updated")
    def notify(payload: dict):
        event = pb.AttributeUpdateEvent(
            graph_id=payload.get("graphId") or "",
            entity_iri=payload.get("entityIri") or "",
            entity_name=payload.get("entityName") or "",
            property_iri=payload.get("propertyIri") or "",
            time_ms=int(payload.get("timeMs") or 0),
            source=_SOURCES.get(str(payload.get("source") or "").upper(),
                                pb.ATTRIBUTE_UPDATE_SOURCE_UNSPECIFIED))
        value = _value_from_dict(payload.get("value"))
        if value is not None:
            event.value.CopyFrom(value)
        resp = servicer.NotifyAttributeUpdated(event, None)
        return ok({"accepted": resp.accepted,
                   "queuedCheckCount": resp.queued_check_count,
                   "queuedCheckIds": list(resp.queued_check_ids),
                   "message": resp.message})

    @app.get("/rules/{rule_id}/checks")
    def query_checks(rule_id: str, project_id: str = "", status: str = "",
                     limit: int = 50, since_ms: int = 0):
        req = pb.QueryChecksRequest(rule_id=rule_id, project_id=project_id,
                                    limit=limit, since_ms=since_ms)
        parsed = _STATUSES.get(status.upper())
        if parsed:
            req.status = parsed
        resp = servicer.QueryChecks(req, None)
        return ok([_check_to_dict(c) for c in resp.checks])

    @app.get("/checks/{check_id}")
    def get_check(check_id: str):
        resp = servicer.GetCheck(pb.GetCheckRequest(check_id=check_id), None)
        if not resp.check.check_id:
            return fail(f"check not found: {check_id}",
                        http_status=404, code=CODE_CHECK_NOT_FOUND)
        return ok(_check_to_dict(resp.check))

    @app.get("/watched-attributes")
    def watched(project_id: str = ""):
        resp = servicer.GetWatchedAttributes(
            pb.GetWatchedAttributesRequest(project_id=project_id), None)
        return ok([{"graphId": a.graph_id, "propertyIri": a.property_iri}
                   for a in resp.attributes])

    # ── KG 变更通知（单边推送入口）──────────────────────────

    def _required(payload, field):
        value = payload.get(field)
        if value is None or str(value).strip() == "":
            return None
        return value

    @app.post("/kg/entities/updated")
    def kg_entity_updated(payload: dict):
        graph_id = _required(payload, "graphId")
        entity_iri = _required(payload, "entityIri")
        entity_type = _required(payload, "entityType")
        operation = _required(payload, "operation")
        if not (graph_id and entity_iri and entity_type and operation):
            return fail("graphId/entityIri/entityType/operation 均为必填",
                        code=CODE_INVALID_PARAM)
        if operation not in ("UPSERT", "DELETE"):
            return fail("operation 必须为 UPSERT 或 DELETE",
                        code=CODE_INVALID_PARAM)
        result = servicer.on_entity_updated(
            graph_id, entity_iri, payload.get("entityName") or "",
            entity_type, operation)
        return ok({"accepted": result["accepted"],
                   "queuedCheckCount": result["queued_check_count"],
                   "queuedCheckIds": result["queued_check_ids"]})

    @app.post("/kg/relations/updated")
    def kg_relation_updated(payload: dict):
        graph_id = _required(payload, "graphId")
        relation_iri = _required(payload, "relationIri")
        subject_iri = _required(payload, "subjectIri")
        object_iri = _required(payload, "objectIri")
        operation = _required(payload, "operation")
        if not (graph_id and relation_iri and subject_iri
                and object_iri and operation):
            return fail("graphId/relationIri/subjectIri/objectIri/operation 均为必填",
                        code=CODE_INVALID_PARAM)
        if operation not in ("ADD", "DELETE"):
            return fail("operation 必须为 ADD 或 DELETE",
                        code=CODE_INVALID_PARAM)
        result = servicer.on_relation_updated(
            graph_id, relation_iri, subject_iri, object_iri, operation)
        return ok({"accepted": result["accepted"],
                   "queuedCheckCount": result["queued_check_count"],
                   "queuedCheckIds": result["queued_check_ids"]})

    return app
