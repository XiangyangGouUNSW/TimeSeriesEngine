"""属性反向索引：(graph_id, property_iri) → rule_ids。

内存结构，启动时从规则表重建；规则增删改时增量维护。
同时维护 rule_id → 属性集合，供订阅同步计算差量。

S 端通知的 property_iri 可能是完整 IRI，也可能是实例的 attributeName。
GBuilder 的新旧属性谓词和属性名共用一组订阅键。
"""
import threading

from src.sparql_extract import local_name

_GB_PROPERTIES = ("http://gbuilder.org/knowledge/prop_",
                  "http://gbuilder.org/knowledge/property/")


def _attr_key(graph_id, property_iri):
    return (graph_id or "", property_iri or "")


def _keys(graph_id, property_iri):
    """增量订阅和全量索引使用相同的属性标识。"""
    for prefix in _GB_PROPERTIES:
        if property_iri.startswith(prefix):
            name = property_iri[len(prefix):]
            if name:
                return {_attr_key(graph_id, name)} | {
                    _attr_key(graph_id, p + name) for p in _GB_PROPERTIES}
    keys = {_attr_key(graph_id, property_iri)}
    name = local_name(property_iri)
    if name and name != property_iri:
        keys.add(_attr_key(graph_id, name))
    return keys


def subscription_keys(attributes, graph_id):
    return {key for attr in attributes if attr.get("property_iri")
            for key in _keys(attr.get("graph_id") or graph_id, attr["property_iri"])}


class AttributeIndex:
    def __init__(self):
        self._lock = threading.Lock()
        self._index = {}          # (graph_id, prop) -> set(rule_id)
        self._by_rule = {}        # rule_id -> set((graph_id, prop))
        self._entity_index = {}   # (graph_id, entity_type) -> set(rule_id)
        self._relation_index = {} # (graph_id, relation_iri) -> set(rule_id)

    def rebuild(self, rules):
        """rules: RuleStore.list_rules() 的 dict 列表。"""
        with self._lock:
            self._index = {}
            self._by_rule = {}
            self._entity_index = {}
            self._relation_index = {}
            for rule in rules:
                self._add_rule_locked(
                    rule["rule_id"],
                    subscription_keys(rule.get("trigger_attributes") or [],
                                      rule.get("graph_id")),
                    rule.get("graph_id") or "",
                    rule.get("trigger_entities") or [],
                    rule.get("trigger_relations") or [])

    def add_rule(self, rule_id, attributes, graph_id,
                 trigger_entities=None, trigger_relations=None):
        """attributes: [{property_iri, graph_id?}]（缺省 graph_id 用参数值）。"""
        with self._lock:
            attrs = subscription_keys(attributes, graph_id)
            self._add_rule_locked(rule_id, attrs, graph_id,
                                  trigger_entities or [], trigger_relations or [])

    def _add_rule_locked(self, rule_id, attrs, graph_id,
                         trigger_entities, trigger_relations):
        if not attrs:
            # 触发属性为空时按规则所属图谱兜底：退化为全图监听，
            # 用 ("*", "") 表示任意属性更新都触发该规则。
            attrs = {("*", "")}
        self._by_rule[rule_id] = attrs
        for key in attrs:
            self._index.setdefault(key, set()).add(rule_id)
        for entity_type in trigger_entities:
            if entity_type:
                self._entity_index.setdefault(
                    _attr_key(graph_id, entity_type), set()).add(rule_id)
        for relation_iri in trigger_relations:
            if relation_iri:
                self._relation_index.setdefault(
                    _attr_key(graph_id, relation_iri), set()).add(rule_id)

    def update_rule(self, rule_id, attributes, graph_id,
                    trigger_entities=None, trigger_relations=None):
        self.remove_rule(rule_id)
        self.add_rule(rule_id, attributes, graph_id,
                      trigger_entities, trigger_relations)

    def remove_rule(self, rule_id):
        with self._lock:
            attrs = self._by_rule.pop(rule_id, set())
            for key in attrs:
                bucket = self._index.get(key)
                if bucket is not None:
                    bucket.discard(rule_id)
                    if not bucket:
                        self._index.pop(key, None)
            for index_map in (self._entity_index, self._relation_index):
                for key in list(index_map):
                    bucket = index_map[key]
                    bucket.discard(rule_id)
                    if not bucket:
                        index_map.pop(key, None)

    def lookup(self, graph_id, property_iri):
        """属性更新事件 → 候选规则 ID（含全图监听）。"""
        with self._lock:
            exact = self._index.get(_attr_key(graph_id, property_iri), set())
            wildcard = self._index.get(("*", ""), set())
            return set(exact) | set(wildcard)

    def lookup_entity(self, graph_id, entity_type):
        """KG 实体变更事件 → 候选规则 ID（按实体类型精确匹配）。"""
        with self._lock:
            return set(self._entity_index.get(
                _attr_key(graph_id, entity_type), set()))

    def lookup_relation(self, graph_id, relation_iri):
        """KG 关系变更事件 → 候选规则 ID（按关系谓词 IRI 精确匹配）。"""
        with self._lock:
            return set(self._relation_index.get(
                _attr_key(graph_id, relation_iri), set()))

    def attributes_of(self, rule_id):
        with self._lock:
            return set(self._by_rule.get(rule_id, set()))

    def unused_keys(self, keys):
        """同一属性可能由多条规则或不同版本的谓词共同订阅。"""
        with self._lock:
            return {key for key in keys if key not in self._index}

    def all_watched(self):
        """全部订阅属性（去重），供 GetWatchedAttributes / 全量对账。"""
        with self._lock:
            result = set()
            for attrs in self._by_rule.values():
                result |= attrs
            return set(result)
