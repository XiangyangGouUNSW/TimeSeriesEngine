from src.attribute_index import AttributeIndex


def test_add_lookup_remove():
    index = AttributeIndex()
    attrs = [{"property_iri": "http://x/temperature"}]
    index.add_rule("rule_1", attrs, "g_1")
    index.add_rule("rule_2", [{"property_iri": "http://x/pressure"}], "g_1")

    assert index.lookup("g_1", "http://x/temperature") == {"rule_1"}
    assert index.lookup("g_1", "http://x/pressure") == {"rule_2"}
    assert index.lookup("g_1", "http://x/unknown") == set()
    assert index.lookup("g_2", "http://x/temperature") == set()  # 图谱隔离

    index.remove_rule("rule_1")
    assert index.lookup("g_1", "http://x/temperature") == set()
    # 本地名别名仍然生效：通知带全 IRI 或属性名都能命中
    assert index.lookup("g_1", "pressure") == {"rule_2"}

    # 每个属性同时注册「完整 IRI」和「本地名」两个键
    assert index.all_watched() == {("g_1", "http://x/pressure"), ("g_1", "pressure")}
    assert index.attributes_of("rule_2") == {("g_1", "http://x/pressure"), ("g_1", "pressure")}


def test_empty_attrs_falls_back_to_wildcard():
    index = AttributeIndex()
    index.add_rule("rule_1", [], "g_1")
    assert index.lookup("g_1", "anything") == {"rule_1"}


def test_rebuild():
    index = AttributeIndex()
    index.rebuild([
        {"rule_id": "r1", "graph_id": "g_1",
         "trigger_attributes": [{"property_iri": "http://x/temperature"}]},
        {"rule_id": "r2", "graph_id": "g_2",
         "trigger_attributes": []},
    ])
    # r2 无触发属性 → 通配监听，任何属性更新都命中 r2
    assert index.lookup("g_1", "http://x/temperature") == {"r1", "r2"}
    assert index.lookup("g_2", "http://x/whatever") == {"r2"}
