"""注册时的轻量 SPARQL 扫描（rdflib）：提取设备变量与触发属性。

不是条件树编译（v0 不做时序约束抽取），只做：
  - 设备变量：rdf:type 三元组的主语变量（如 ?press）
  - 触发属性：以该设备变量为主语的三元组的谓词 IRI 列表
"""
from rdflib import URIRef, Variable
from rdflib.plugins.sparql import prepareQuery
from rdflib.plugins.sparql.parserutils import CompValue

_RDF_TYPE = URIRef("http://www.w3.org/1999/02/22-rdf-syntax-ns#type")


def _walk_triples(node, acc):
    """遍历查询代数树，收集 (subject, predicate, object) 三元组。

    rdflib 解析后的三元组在 BGP（或 TriplesBlock）节点的 triples 列表里。
    """
    if isinstance(node, CompValue):
        if node.name in ("BGP", "TriplesBlock"):
            for t in node.get("triples", []):
                acc.append(t)
        for value in node.values():
            if isinstance(value, (list, tuple)):
                for item in value:
                    _walk_triples(item, acc)
            elif isinstance(value, CompValue):
                _walk_triples(value, acc)
    elif isinstance(node, (list, tuple)):
        for item in node:
            _walk_triples(item, acc)


def extract_from_sparql(sparql_text):
    """返回 (device_var, [property_iri])；识别不出时返回 (None, [])。"""
    try:
        query = prepareQuery(sparql_text)
    except Exception:
        return None, []

    triples = []
    _walk_triples(query.algebra, triples)

    device_var = None
    for subject, predicate, _ in triples:
        if isinstance(subject, Variable) and predicate == _RDF_TYPE:
            device_var = subject
            break

    property_iris = []
    seen = set()
    for subject, predicate, _ in triples:
        if device_var is not None and subject != device_var:
            continue
        if isinstance(predicate, URIRef) and predicate != _RDF_TYPE:
            iri = str(predicate)
            if iri not in seen:
                seen.add(iri)
                property_iris.append(iri)

    return (str(device_var) if device_var is not None else None, property_iris)


def local_name(iri):
    """IRI 的本地名（取最后一个 / 或 # 之后的部分），用于与 properties_json 键对应。"""
    text = (iri or "")
    for sep in ("#", "/"):
        idx = text.rfind(sep)
        if idx >= 0:
            return text[idx + 1:]
    return text
