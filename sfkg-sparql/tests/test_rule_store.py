from src.rule_store import RuleStore, new_check_id

RULE = {
    "project_id": "p_1001",
    "graph_id": "g_3001",
    "ontology_version_id": "ov_2001",
    "name": "温度超限",
    "description": "",
    "sparql_text": "SELECT ?t WHERE { ?p a f:X ; f:temperature ?t . }",
    "device_var": "p",
    "mode": "BOTH",
    "data_missing_policy": "MISS",
    "min_interval_ms": 0,
    "enabled": True,
    "trigger_attributes": [{"property_iri": "http://x/temperature"}],
    "actions": [{"action_id": "action_1",
                 "param_bindings": {"temperature": "temperature"}}],
}


def test_rule_crud(tmp_path):
    store = RuleStore(str(tmp_path / "test.db"))
    try:
        rule_id = store.insert_rule(dict(RULE))
        assert rule_id.startswith("rule_")

        got = store.get_rule(rule_id)
        assert got is not None
        assert got["name"] == "温度超限"
        assert got["trigger_attributes"][0]["property_iri"] == "http://x/temperature"
        assert got["actions"][0]["param_bindings"] == {"temperature": "temperature"}

        assert len(store.list_rules(project_id="p_1001")) == 1
        assert store.list_rules(project_id="p_other") == []
        assert store.list_rules(enabled=True) and not store.list_rules(enabled=False)
        assert store.list_rules(keyword="温度")
        assert not store.list_rules(keyword="不存在")

        updated = dict(RULE)
        updated["name"] = "温度超限v2"
        updated["enabled"] = False
        assert store.update_rule(rule_id, updated)
        got = store.get_rule(rule_id)
        assert got["name"] == "温度超限v2" and not got["enabled"]

        assert store.delete_rule(rule_id)
        assert store.get_rule(rule_id) is None
        assert not store.delete_rule(rule_id)
    finally:
        store.close()


def test_check_records(tmp_path):
    store = RuleStore(str(tmp_path / "test.db"))
    try:
        rule_id = store.insert_rule(dict(RULE))
        check = {
            "check_id": new_check_id(),
            "rule_id": rule_id,
            "project_id": "p_1001",
            "graph_id": "g_3001",
            "invoked_at_ms": 1000,
            "trigger": {"type": "MANUAL", "note": "t"},
            "status": "HIT",
            "device_iri": "http://x/press-04",
            "entity_name": "4号冲压机",
            "select_rows": [{"bindings": {"temperature": 98.5}}],
            "action_receipts": [{"action_id": "action_1", "success": True}],
            "message": "",
        }
        check_id = store.save_check(check)
        got = store.get_check(check_id)
        assert got["status"] == "HIT"
        assert got["select_rows"][0]["bindings"]["temperature"] == 98.5
        assert got["trigger"]["type"] == "MANUAL"

        results = store.query_checks(rule_id=rule_id, status="HIT")
        assert len(results) == 1
        assert store.query_checks(rule_id=rule_id, status="MISS") == []
    finally:
        store.close()
