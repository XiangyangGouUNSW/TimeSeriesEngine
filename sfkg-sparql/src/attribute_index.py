"""属性反向索引：(graph_id, property_iri) → rule_ids。

内存结构，启动时从规则表重建；规则增删改时增量维护。
同时维护 rule_id → 属性集合，供订阅同步计算差量。
"""
import threading


def _attr_key(graph_id, property_iri):
    return (graph_id or "", property_iri or "")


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
                attrs = {
                    _attr_key(a.get("graph_id") or rule_graph, a.get("property_iri"))
                    for a in (rule.get("trigger_attributes") or [])
                }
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
            attrs = {
                _attr_key(a.get("graph_id") or graph_id or "", a.get("property_iri"))
                for a in attributes
            } or {("*", "")}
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
