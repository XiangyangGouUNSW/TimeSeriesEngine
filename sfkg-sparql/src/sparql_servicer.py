"""SparqlRuleService gRPC 实现。"""
import logging
import threading
import time

import sparql_rule_pb2 as pb
import sparql_rule_pb2_grpc as pb_grpc

from src import proto_convert as pc
from src import sparql_extract
from src.rule_store import new_check_id
from src.scheduler import ScheduleRunner

LOG = logging.getLogger("sparql.servicer")

_MONITOR_MODES = {"MONITOR", "BOTH"}


class SparqlRuleServicer(pb_grpc.SparqlRuleServiceServicer):
    def __init__(self, store, index, engine, queue, syncer):
        self._store = store
        self._index = index
        self._engine = engine
        self._queue = queue
        self._syncer = syncer
        self._throttle = {}          # (rule_id, device_iri) -> last_invoked_ms
        self._throttle_guard = threading.Lock()
        self._scheduler = ScheduleRunner(store, self._submit_scheduled)

    def start(self):
        """启动后台定时调度线程（由入口在 queue.start() 后调用）。"""
        self._scheduler.start()

    def stop(self):
        self._scheduler.stop()

    # ── 规则管理 ────────────────────────────────────────────

    def RegisterRule(self, request, context):
        config = request.config
        response = pb.RegisterRuleResponse()
        error = self._validate(config)
        if error:
            response.success = False
            response.message = error
            return response

        rule = pc.rule_config_from_pb(config)

        # 缺省时从 SPARQL 提取设备变量与触发属性
        if request.extract_from_query or not rule["device_var"] or not rule["trigger_attributes"]:
            device_var, attrs = sparql_extract.extract_from_sparql(rule["sparql_text"])
            if not rule["device_var"] and device_var:
                rule["device_var"] = device_var
                response.extracted_device_var.append(device_var)
            if not rule["trigger_attributes"] and attrs:
                rule["trigger_attributes"] = [
                    {"property_iri": iri, "class_iri": ""} for iri in attrs
                ]
                for iri in attrs:
                    item = response.extracted_attributes.add()
                    item.graph_id = rule["graph_id"]
                    item.property_iri = iri

        if not rule["device_var"]:
            # 定时规则不限定设备（全图枚举，如报工单校验/收件人匹配），允许缺省
            if int(rule.get("schedule_interval_ms") or 0) <= 0:
                response.success = False
                response.message = ("device_var is required: "
                                    "could not infer device variable from query")
                return response

        rule_id = self._store.insert_rule(rule)
        rule["rule_id"] = rule_id
        self._index.add_rule(rule_id, rule["trigger_attributes"], rule["graph_id"],
                             rule.get("trigger_entities"), rule.get("trigger_relations"))
        self._syncer.on_rule_added(rule_id, rule["trigger_attributes"], rule["graph_id"])
        self._scheduler.on_rule_changed(rule_id)

        response.success = True
        response.rule_id = rule_id
        LOG.info("registered rule %s (%s)", rule_id, rule.get("name"))
        return response

    def UpdateRule(self, request, context):
        response = pb.RuleAck()
        old = self._store.get_rule(request.rule_id)
        if old is None:
            response.success = False
            response.message = f"rule not found: {request.rule_id}"
            return response
        error = self._validate(request.config)
        if error:
            response.success = False
            response.message = error
            return response
        rule = pc.rule_config_from_pb(request.config)
        if not rule["device_var"] and int(rule.get("schedule_interval_ms") or 0) <= 0:
            response.success = False
            response.message = "device_var is required"
            return response

        self._store.update_rule(request.rule_id, rule)
        rule["rule_id"] = request.rule_id
        self._index.update_rule(request.rule_id, rule["trigger_attributes"],
                                rule["graph_id"], rule.get("trigger_entities"),
                                rule.get("trigger_relations"))
        self._syncer.on_rule_changed(
            request.rule_id, old["trigger_attributes"],
            rule["trigger_attributes"], rule["graph_id"], old_graph_id=old["graph_id"])
        self._scheduler.on_rule_changed(request.rule_id)
        response.success = True
        return response

    def DeleteRule(self, request, context):
        response = pb.RuleAck()
        old = self._store.get_rule(request.rule_id)
        if old is None:
            response.success = False
            response.message = f"rule not found: {request.rule_id}"
            return response
        self._store.delete_rule(request.rule_id)
        self._index.remove_rule(request.rule_id)
        self._syncer.on_rule_removed(request.rule_id,
                                     old["trigger_attributes"], old["graph_id"])
        self._scheduler.on_rule_changed(request.rule_id)
        response.success = True
        return response

    def ListRules(self, request, context):
        response = pb.ListRulesResponse()
        rules = self._store.list_rules(
            project_id=request.project_id or None,
            graph_id=request.graph_id or None,
            enabled=request.enabled if request.HasField("enabled") else None,
            keyword=request.keyword or None)
        for rule in rules:
            summary = response.rules.add()
            summary.rule_id = rule["rule_id"]
            summary.project_id = rule["project_id"]
            summary.graph_id = rule["graph_id"]
            summary.name = rule["name"]
            summary.description = rule.get("description", "")
            summary.trigger_attribute_count = len(rule["trigger_attributes"])
            summary.action_count = len(rule["actions"])
            summary.mode = pc._MODE_MAP.get(rule["mode"], pb.RULE_MODE_BOTH)
            summary.enabled = rule["enabled"]
            summary.updated_at_ms = int(rule.get("updated_at_ms") or 0)
            summary.schedule_interval_ms = int(rule.get("schedule_interval_ms") or 0)
        return response

    def GetRule(self, request, context):
        response = pb.GetRuleResponse()
        rule = self._store.get_rule(request.rule_id)
        if rule is not None:
            response.rule_id = rule["rule_id"]
            response.created_at_ms = int(rule.get("created_at_ms") or 0)
            response.updated_at_ms = int(rule.get("updated_at_ms") or 0)
            pc.rule_config_to_pb(rule, response.config)
        return response

    # ── 手动调用（同步执行，未来机器调用）───────────────────

    def InvokeRule(self, request, context):
        response = pb.InvokeRuleResponse()
        rule = self._store.get_rule(request.rule_id)
        if rule is None:
            response.check.rule_id = request.rule_id
            response.check.status = pb.CHECK_STATUS_FAILED
            response.check.message = f"rule not found: {request.rule_id}"
            return response
        check = self._engine.execute_check(rule, {
            "check_id": new_check_id(),
            "device_iri": request.device_iri or "",
            "device_name": request.device_name or "",
            "bindings": dict(request.bindings) or None,
            "trigger": {"type": "MANUAL", "note": request.trigger_note or ""},
        })
        self._store.save_check(check)
        LOG.info("manual invoke done: rule=%s status=%s device=%s rows=%d %s",
                 rule["rule_id"], check["status"], check["entity_name"] or "-",
                 len(check["select_rows"]), check["message"] or "")
        pc.check_to_pb(check, response.check)
        return response

    # ── 属性更新通知（异步受理）─────────────────────────────

    def NotifyAttributeUpdated(self, request, context):
        response = pb.NotifyAck()
        event = pc.attribute_event_from_pb(request)
        rule_ids = self._index.lookup(event["graph_id"], event["property_iri"])
        LOG.info("attribute update received: graph=%s entity=%s property=%s "
                 "value=%s source=%s matched_rules=%s",
                 event["graph_id"], event["entity_iri"], event["property_iri"],
                 event["value"], event["source"], sorted(rule_ids))
        if not rule_ids:
            response.accepted = True
            response.message = "no rule watches this attribute"
            return response

        accepted = 0
        for rule_id in rule_ids:
            rule = self._store.get_rule(rule_id)
            if rule is None or not rule["enabled"] or rule["mode"] not in _MONITOR_MODES:
                continue
            if not self._throttle_ok(rule, event["entity_iri"]):
                continue
            check_id = new_check_id()
            task = {
                "rule": rule,
                "context": {
                    "check_id": check_id,
                    "device_iri": event["entity_iri"],
                    "device_name": event["entity_name"],
                    "trigger": {"type": "ATTRIBUTE_UPDATE", "attribute_event": event},
                },
            }
            if self._queue.submit(task):
                response.queued_check_ids.append(check_id)
                accepted += 1
        response.accepted = True
        response.queued_check_count = accepted
        if accepted == 0:
            response.message = "matched rules throttled or queue full"
        return response

    def _submit_scheduled(self, rule):
        """定时到期：走与属性通知相同的入队流程（不限定设备，全图枚举）。

        返回是否成功入队；失败（节流或队列满）由调度器稍后重试。
        """
        if not self._throttle_ok(rule, ""):
            return False
        check_id = new_check_id()
        task = {
            "rule": rule,
            "context": {
                "check_id": check_id,
                "device_iri": "",
                "device_name": "",
                "trigger": {"type": "SCHEDULED", "note": "scheduled"},
            },
        }
        if self._queue.submit(task):
            LOG.info("scheduled check submitted: rule=%s interval_ms=%s",
                     rule["rule_id"], rule.get("schedule_interval_ms"))
            return True
        return False

    # ── KG 变更通知（实体 / 关系，与属性通知同一套分发逻辑）──

    def _notify_kg(self, trigger_type, key_value, device_iri,
                   device_name, note, lookup):
        """通用分发：lookup(graph_id, key) → 规则 → 过滤 → 节流 → 入队。

        返回 {accepted, queued_check_count, queued_check_ids}。
        """
        result = {"accepted": True, "queued_check_count": 0,
                  "queued_check_ids": []}
        graph_id = key_value.get("graph_id", "")
        rule_ids = lookup(graph_id, key_value["key"])
        LOG.info("kg %s received: graph=%s key=%s matched_rules=%s",
                 trigger_type, graph_id, key_value["key"], sorted(rule_ids))
        for rule_id in rule_ids:
            rule = self._store.get_rule(rule_id)
            if rule is None or not rule["enabled"] or rule["mode"] not in _MONITOR_MODES:
                continue
            if not self._throttle_ok(rule, device_iri or ""):
                continue
            check_id = new_check_id()
            task = {
                "rule": rule,
                "context": {
                    "check_id": check_id,
                    "device_iri": device_iri or "",
                    "device_name": device_name or "",
                    "trigger": {"type": trigger_type, "note": note},
                },
            }
            if self._queue.submit(task):
                result["queued_check_ids"].append(check_id)
                result["queued_check_count"] += 1
        return result

    def on_entity_updated(self, graph_id, entity_iri, entity_name,
                          entity_type, operation="UPSERT"):
        """KG 实体变更通知：按实体类型找规则，注入设备限定执行。"""
        return self._notify_kg(
            "ENTITY_UPDATE",
            {"graph_id": graph_id, "key": entity_type},
            entity_iri, entity_name,
            f"entity {operation.lower()}: {entity_type}",
            self._index.lookup_entity)

    def on_relation_updated(self, graph_id, relation_iri, subject_iri,
                            object_iri, operation="ADD"):
        """KG 关系变更通知：按关系谓词找规则，全图执行（不限定设备）。"""
        return self._notify_kg(
            "RELATION_UPDATE",
            {"graph_id": graph_id, "key": relation_iri},
            "", "",
            f"relation {operation.lower()}: {relation_iri}",
            self._index.lookup_relation)

    def _throttle_ok(self, rule, device_iri):
        interval = int(rule.get("min_interval_ms") or 0)
        if interval <= 0:
            return True
        key = (rule["rule_id"], device_iri or "")
        now = time.time() * 1000
        with self._throttle_guard:
            last = self._throttle.get(key)
            if last is not None and now - last < interval:
                return False
            self._throttle[key] = now
            if len(self._throttle) > 10000:
                self._throttle.clear()  # v0 防膨胀的粗放清理
        return True

    # ── 检查记录 ────────────────────────────────────────────

    def QueryChecks(self, request, context):
        response = pb.QueryChecksResponse()
        checks = self._store.query_checks(
            rule_id=request.rule_id or None,
            project_id=request.project_id or None,
            status=pc._STATUS_REV.get(request.status) if request.status else None,
            limit=request.limit or 50,
            since_ms=request.since_ms or None)
        for check in checks:
            pc.check_to_pb(check, response.checks.add())
        return response

    def GetCheck(self, request, context):
        response = pb.GetCheckResponse()
        check = self._store.get_check(request.check_id)
        if check is not None:
            pc.check_to_pb(check, response.check)
        return response

    # ── 订阅表（S 端启动恢复用）─────────────────────────────

    def GetWatchedAttributes(self, request, context):
        response = pb.GetWatchedAttributesResponse()
        for graph_id, property_iri in sorted(self._index.all_watched()):
            if graph_id == "*" or not property_iri:
                continue
            item = response.attributes.add()
            item.graph_id = graph_id
            item.property_iri = property_iri
        return response

    # ── 校验 ────────────────────────────────────────────────

    @staticmethod
    def _validate(config):
        if not config.project_id:
            return "project_id is required"
        if not config.graph_id:
            return "graph_id is required"
        if not config.name:
            return "name is required"
        if not config.sparql_text.strip():
            return "sparql_text is required"
        return None
