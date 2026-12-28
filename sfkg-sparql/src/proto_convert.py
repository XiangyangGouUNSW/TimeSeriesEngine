"""内部 dict ↔ protobuf 消息转换。"""
import sparql_rule_pb2 as pb

_MODE_MAP = {
    "MANUAL": pb.RULE_MODE_MANUAL,
    "MONITOR": pb.RULE_MODE_MONITOR,
    "BOTH": pb.RULE_MODE_BOTH,
}
_MODE_REV = {v: k for k, v in _MODE_MAP.items()}

_POLICY_MAP = {
    "MISS": pb.DATA_MISSING_POLICY_MISS,
    "INSUFFICIENT": pb.DATA_MISSING_POLICY_INSUFFICIENT,
}
_POLICY_REV = {v: k for k, v in _POLICY_MAP.items()}

_STATUS_MAP = {
    "HIT": pb.CHECK_STATUS_HIT,
    "MISS": pb.CHECK_STATUS_MISS,
    "INSUFFICIENT": pb.CHECK_STATUS_INSUFFICIENT,
    "FAILED": pb.CHECK_STATUS_FAILED,
}
_STATUS_REV = {v: k for k, v in _STATUS_MAP.items()}

_TRIGGER_MAP = {
    "MANUAL": pb.CheckTrigger.TRIGGER_TYPE_MANUAL,
    "ATTRIBUTE_UPDATE": pb.CheckTrigger.TRIGGER_TYPE_ATTRIBUTE_UPDATE,
    "CONSTRAINT_TRANSITION": pb.CheckTrigger.TRIGGER_TYPE_CONSTRAINT_TRANSITION,
    "SCHEDULED": pb.CheckTrigger.TRIGGER_TYPE_SCHEDULED,
    "ENTITY_UPDATE": pb.CheckTrigger.TRIGGER_TYPE_ENTITY_UPDATE,
    "RELATION_UPDATE": pb.CheckTrigger.TRIGGER_TYPE_RELATION_UPDATE,
}
_TRIGGER_REV = {v: k for k, v in _TRIGGER_MAP.items()}

_SOURCE_MAP = {
    "TIMESERIES_SYNC": pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC,
    "MANUAL_EDIT": pb.ATTRIBUTE_UPDATE_SOURCE_MANUAL_EDIT,
}


def _fill_typed_value(target, value):
    if isinstance(value, bool):
        target.bool_value = value
    elif isinstance(value, int):
        target.int64_value = value
    elif isinstance(value, float):
        target.double_value = value
    else:
        target.string_value = "" if value is None else str(value)


def rule_config_from_pb(config: pb.RuleConfig):
    return {
        "project_id": config.project_id,
        "graph_id": config.graph_id,
        "ontology_version_id": config.ontology_version_id,
        "name": config.name,
        "description": config.description,
        "sparql_text": config.sparql_text,
        "device_var": config.device_var,
        "trigger_attributes": [
            {"property_iri": a.property_iri, "class_iri": a.class_iri}
            for a in config.trigger_attributes
        ],
        "actions": [
            {"action_id": a.action_id, "param_bindings": dict(a.param_bindings)}
            for a in config.actions
        ],
        "mode": _MODE_REV.get(config.mode, "BOTH"),
        "data_missing_policy": _POLICY_REV.get(config.data_missing_policy, "MISS"),
        "min_interval_ms": config.min_interval_ms,
        "enabled": config.enabled,
        "schedule_interval_ms": config.schedule_interval_ms,
        "trigger_entities": list(config.trigger_entities),
        "trigger_relations": list(config.trigger_relations),
    }


def rule_config_to_pb(rule: dict, target: pb.RuleConfig):
    target.project_id = rule.get("project_id", "")
    target.graph_id = rule.get("graph_id", "")
    target.ontology_version_id = rule.get("ontology_version_id", "")
    target.name = rule.get("name", "")
    target.description = rule.get("description", "")
    target.sparql_text = rule.get("sparql_text", "")
    target.device_var = rule.get("device_var", "")
    target.mode = _MODE_MAP.get(rule.get("mode", "BOTH"), pb.RULE_MODE_BOTH)
    target.data_missing_policy = _POLICY_MAP.get(
        rule.get("data_missing_policy", "MISS"), pb.DATA_MISSING_POLICY_MISS)
    target.min_interval_ms = int(rule.get("min_interval_ms") or 0)
    target.enabled = bool(rule.get("enabled", True))
    target.schedule_interval_ms = int(rule.get("schedule_interval_ms") or 0)
    del target.trigger_entities[:]
    target.trigger_entities.extend(rule.get("trigger_entities") or [])
    del target.trigger_relations[:]
    target.trigger_relations.extend(rule.get("trigger_relations") or [])
    del target.trigger_attributes[:]
    for attr in rule.get("trigger_attributes") or []:
        item = target.trigger_attributes.add()
        item.property_iri = attr.get("property_iri", "")
        item.class_iri = attr.get("class_iri", "")
    del target.actions[:]
    for action in rule.get("actions") or []:
        item = target.actions.add()
        item.action_id = action.get("action_id", "")
        for field, var in (action.get("param_bindings") or {}).items():
            item.param_bindings[field] = var


def attribute_event_from_pb(event: pb.AttributeUpdateEvent):
    value = None
    kind = event.value.WhichOneof("kind")
    if kind:
        value = getattr(event.value, kind)
    return {
        "graph_id": event.graph_id,
        "entity_iri": event.entity_iri,
        "entity_name": event.entity_name,
        "property_iri": event.property_iri,
        "value": value,
        "time_ms": event.time_ms,
        "source": ("TIMESERIES_SYNC"
                   if event.source == pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC
                   else "MANUAL_EDIT"),
    }


def check_to_pb(check: dict, target: pb.CheckRecord):
    target.check_id = check.get("check_id", "")
    target.rule_id = check.get("rule_id", "")
    target.project_id = check.get("project_id", "")
    target.graph_id = check.get("graph_id", "")
    target.invoked_at_ms = int(check.get("invoked_at_ms") or 0)
    target.status = _STATUS_MAP.get(check.get("status"), pb.CHECK_STATUS_UNSPECIFIED)
    target.device_iri = check.get("device_iri", "")
    target.entity_name = check.get("entity_name", "")
    target.message = check.get("message", "")

    trigger = check.get("trigger") or {}
    ttype = trigger.get("type") or "MANUAL"
    target.trigger.type = _TRIGGER_MAP.get(ttype, pb.CheckTrigger.TRIGGER_TYPE_MANUAL)
    target.trigger.note = trigger.get("note", "")
    attr_event = trigger.get("attribute_event")
    if attr_event:
        e = target.trigger.attribute_event
        e.graph_id = attr_event.get("graph_id", "")
        e.entity_iri = attr_event.get("entity_iri", "")
        e.entity_name = attr_event.get("entity_name", "")
        e.property_iri = attr_event.get("property_iri", "")
        e.time_ms = int(attr_event.get("time_ms") or 0)
        e.source = _SOURCE_MAP.get(attr_event.get("source", "TIMESERIES_SYNC"),
                                   pb.ATTRIBUTE_UPDATE_SOURCE_UNSPECIFIED)
        _fill_typed_value(e.value, attr_event.get("value"))

    del target.select_rows[:]
    for row in check.get("select_rows") or []:
        item = target.select_rows.add()
        for var, value in (row.get("bindings") or {}).items():
            _fill_typed_value(item.bindings[var], value)

    del target.action_receipts[:]
    for receipt in check.get("action_receipts") or []:
        r = target.action_receipts.add()
        r.action_id = receipt.get("action_id", "")
        r.action_code = receipt.get("action_code", "")
        r.success = bool(receipt.get("success"))
        r.http_status = int(receipt.get("http_status") or 0)
        r.request_body_json = receipt.get("request_body_json", "")
        r.response_body = receipt.get("response_body", "")
        r.error = receipt.get("error", "")
        r.attempts = int(receipt.get("attempts") or 0)
        r.started_at_ms = int(receipt.get("started_at_ms") or 0)
        r.ended_at_ms = int(receipt.get("ended_at_ms") or 0)
    return target
