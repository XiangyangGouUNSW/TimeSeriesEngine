#!/usr/bin/env python3
"""SPARQL 规则模块 gRPC 测试客户端（命令行）。

用法（在模块根目录）：
  PYTHONPATH=. python tools/rule_client.py register --name 温度超限
  PYTHONPATH=. python tools/rule_client.py list
  PYTHONPATH=. python tools/rule_client.py invoke --rule-id rule_xxx --device-iri <IRI>
  PYTHONPATH=. python tools/rule_client.py notify --graph-id g_3001 --entity-iri <IRI> \
      --property-iri http://gbuilder.org/ontology/ov_2001/temperature --value 98.5
  PYTHONPATH=. python tools/rule_client.py checks --rule-id rule_xxx
"""
import argparse
import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
for _p in (str(_ROOT), str(_ROOT / "generated")):
    sys.path.insert(0, _p)

import grpc  # noqa: E402

import sparql_rule_pb2 as pb  # noqa: E402
import sparql_rule_pb2_grpc as pb_grpc  # noqa: E402

NS = "http://gbuilder.org/ontology/ov_2001/"

SAMPLE_SPARQL = (
    "PREFIX f: <" + NS + ">\n"
    "SELECT ?temperature WHERE {\n"
    "  ?press a f:StampingPress ;\n"
    "         f:temperature ?temperature ;\n"
    "         f:operatingMode f:Production .\n"
    "}"
)


def _stub(address):
    channel = grpc.insecure_channel(address)
    return pb_grpc.SparqlRuleServiceStub(channel)


def _print_check(check):
    print(f"check_id={check.check_id} status={pb.CheckStatus.Name(check.status)}")
    print(f"  device={check.device_iri or '-'} entity={check.entity_name or '-'}")
    print(f"  message={check.message or '-'}")
    for row in check.select_rows:
        print(f"  row: {dict(row.bindings)}")
    for receipt in check.action_receipts:
        print(f"  action {receipt.action_code or receipt.action_id}: "
              f"success={receipt.success} http={receipt.http_status} "
              f"attempts={receipt.attempts} error={receipt.error or '-'}")
        if receipt.request_body_json:
            print(f"    body: {receipt.request_body_json}")


def cmd_register(args):
    config = pb.RuleConfig(
        project_id=args.project_id,
        graph_id=args.graph_id,
        ontology_version_id=args.ontology_version_id,
        name=args.name,
        description=args.description or "",
        sparql_text=args.sparql or SAMPLE_SPARQL,
        device_var=args.device_var,
        trigger_attributes=[pb.TriggerAttribute(property_iri=NS + "temperature")],
        actions=[pb.ActionBinding(
            action_id=args.action_id,
            param_bindings={"temperature": "temperature"})],
        mode=pb.RULE_MODE_BOTH,
        data_missing_policy=pb.DATA_MISSING_POLICY_MISS,
        enabled=True,
    )
    resp = _stub(args.address).RegisterRule(
        pb.RegisterRuleRequest(config=config, extract_from_query=args.extract))
    print(f"success={resp.success} rule_id={resp.rule_id or '-'} "
          f"message={resp.message or '-'}")
    if resp.extracted_device_var:
        print(f"  extracted device_var={list(resp.extracted_device_var)}")


def cmd_list(args):
    resp = _stub(args.address).ListRules(pb.ListRulesRequest(project_id=args.project_id))
    for rule in resp.rules:
        print(f"{rule.rule_id}  {rule.name}  graph={rule.graph_id} "
              f"mode={pb.RuleMode.Name(rule.mode)} enabled={rule.enabled} "
              f"attrs={rule.trigger_attribute_count} actions={rule.action_count}")


def cmd_invoke(args):
    resp = _stub(args.address).InvokeRule(pb.InvokeRuleRequest(
        rule_id=args.rule_id, device_iri=args.device_iri or "",
        device_name=args.device_name or "", trigger_note=args.note or ""))
    _print_check(resp.check)


def cmd_notify(args):
    event = pb.AttributeUpdateEvent(
        graph_id=args.graph_id,
        entity_iri=args.entity_iri,
        entity_name=args.entity_name or "",
        property_iri=args.property_iri,
        time_ms=int(time.time() * 1000),
        source=pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC,
    )
    if args.value is not None:
        event.value.double_value = float(args.value)
    resp = _stub(args.address).NotifyAttributeUpdated(event)
    print(f"accepted={resp.accepted} queued={resp.queued_check_count} "
          f"ids={list(resp.queued_check_ids)} message={resp.message or '-'}")


def cmd_checks(args):
    resp = _stub(args.address).QueryChecks(pb.QueryChecksRequest(
        rule_id=args.rule_id or "", limit=args.limit))
    for check in resp.checks:
        _print_check(check)
        print()


def cmd_watched(args):
    resp = _stub(args.address).GetWatchedAttributes(
        pb.GetWatchedAttributesRequest())
    for attr in resp.attributes:
        print(f"{attr.graph_id}  {attr.property_iri}")


def main():
    parser = argparse.ArgumentParser(description="SPARQL rule module gRPC client")
    parser.add_argument("--address", default="127.0.0.1:50054")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("register")
    p.add_argument("--project-id", default="p_1001")
    p.add_argument("--graph-id", default="g_3001")
    p.add_argument("--ontology-version-id", default="ov_2001")
    p.add_argument("--name", default="冲压机温度超限告警")
    p.add_argument("--description", default="")
    p.add_argument("--sparql", default=None, help="SPARQL 文件路径；缺省用内置示例")
    p.add_argument("--device-var", default="press")
    p.add_argument("--action-id", default="action_1")
    p.add_argument("--extract", action="store_true",
                   help="缺省 device_var/触发属性时由模块从 SPARQL 提取")

    p = sub.add_parser("list")
    p.add_argument("--project-id", default="")

    p = sub.add_parser("invoke")
    p.add_argument("--rule-id", required=True)
    p.add_argument("--device-iri", default="")
    p.add_argument("--device-name", default="")
    p.add_argument("--note", default="rule_client manual invoke")

    p = sub.add_parser("notify")
    p.add_argument("--graph-id", default="g_3001")
    p.add_argument("--entity-iri", required=True)
    p.add_argument("--entity-name", default="")
    p.add_argument("--property-iri", required=True)
    p.add_argument("--value", default=None)

    p = sub.add_parser("checks")
    p.add_argument("--rule-id", default="")
    p.add_argument("--limit", type=int, default=10)

    sub.add_parser("watched")

    args = parser.parse_args()
    if args.command == "register":
        if args.sparql:
            args.sparql = Path(args.sparql).read_text(encoding="utf-8")
        cmd_register(args)
    elif args.command == "list":
        cmd_list(args)
    elif args.command == "invoke":
        cmd_invoke(args)
    elif args.command == "notify":
        cmd_notify(args)
    elif args.command == "checks":
        cmd_checks(args)
    elif args.command == "watched":
        cmd_watched(args)


if __name__ == "__main__":
    main()
