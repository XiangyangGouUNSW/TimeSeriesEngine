"""属性反向索引：(graph_id, property_iri) → rule_ids。

内存结构，启动时从规则表重建；规则增删改时增量维护。
同时维护 rule_id → 属性集合，供订阅同步计算差量。

标识归一化：平台把属性值打包在 properties_json（键=属性名），S 端通知的
property_iri 可能是完整 IRI 也可能是属性名（实例配置 propertyIri 缺省回退
attributeName）。因此每个触发属性同时用「完整 IRI」和「本地名」两个键入索引，
通知带哪种都能命中。
"""
import threading

from src.sparql_extract import local_name


def _attr_key(graph_id, property_iri):
    return (graph_id or "", property_iri or "")


def _keys(graph_id, property_iri):
    """(graphId, IRI) 与 (graphId, 本地名) 两个索引键（本地名=IRI 时只留一个）。"""
    keys = {_attr_key(graph_id, property_iri)}
    name = local_name(property_iri)
    if name and name != property_iri:
        keys.add(_attr_key(graph_id, name))
    return keys


class AttributeIndex:
    def __init__(self):
        self._lock = threading.Lock()
        self._index = {}          # (graph_id, prop) -> set(rule_id)
        self._by_rule = {}        # rule_id -> set((graph_id, prop))

    def rebuild(self, rules):
        """rules: RuleStore.list_rules() 的 dict 列表。"""
        with self._lock:
            self._index = {}
            self._by_rule = {}
            for rule in rules:
                rule_graph = rule.get("graph_id") or ""
                attrs = set()
                for a in (rule.get("trigger_attributes") or []):
                    attrs |= _keys(a.get("graph_id") or rule_graph,
                                   a.get("property_iri"))
                if not attrs:
                    # 触发属性为空时按规则所属图谱兜底：退化为全图监听，
                    # 用 ("*", "") 表示任意属性更新都触发该规则。
                    attrs = {("*", "")}
                self._by_rule[rule["rule_id"]] = attrs
                for key in attrs:
                    self._index.setdefault(key, set()).add(rule["rule_id"])

    def add_rule(self, rule_id, attributes, graph_id):
        """attributes: [{property_iri, graph_id?}]（缺省 graph_id 用参数值）。"""
        with self._lock:
            attrs = set()
            for a in attributes:
                attrs |= _keys(a.get("graph_id") or graph_id or "",
                               a.get("property_iri"))
            if not attrs:
                attrs = {("*", "")}
            self._by_rule[rule_id] = attrs
            for key in attrs:
                self._index.setdefault(key, set()).add(rule_id)

    def update_rule(self, rule_id, attributes, graph_id):
        self.remove_rule(rule_id)
        self.add_rule(rule_id, attributes, graph_id)

    def remove_rule(self, rule_id):
        with self._lock:
            attrs = self._by_rule.pop(rule_id, set())
            for key in attrs:
                bucket = self._index.get(key)
                if bucket is not None:
                    bucket.discard(rule_id)
                    if not bucket:
                        self._index.pop(key, None)

    def lookup(self, graph_id, property_iri):
        """属性更新事件 → 候选规则 ID（含全图监听）。"""
        with self._lock:
            exact = self._index.get(_attr_key(graph_id, property_iri), set())
            wildcard = self._index.get(("*", ""), set())
            return set(exact) | set(wildcard)

    def attributes_of(self, rule_id):
        with self._lock:
            return set(self._by_rule.get(rule_id, set()))

    def all_watched(self):
        """全部订阅属性（去重），供 GetWatchedAttributes / 全量对账。"""
        with self._lock:
            result = set()
            for attrs in self._by_rule.values():
                result |= attrs
            return set(result)
