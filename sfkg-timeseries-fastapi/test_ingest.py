import json
import os
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import httpx
from fastapi.testclient import TestClient

from catalog import database, ingest_for_task, task_for
from ingest import InvalidMessage, Service, ServiceError, Task, prepare
from main import app
from worker import consume, consumer_config


class IngestTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        env = patch.dict(os.environ, {"TIMESERIES_CATALOG_DB": str(Path(temporary.name) / "catalog.db")})
        env.start()
        self.addCleanup(env.stop)
        folder = Path(__file__).resolve().parent
        self.task = Task.model_validate_json((folder / "kafka-task.example.json").read_bytes())
        self.message = {
            "productKey": next(iter(self.task.products)),
            "deviceKey": "charging-station-1",
            "deviceName": "充电桩",
            "properties": json.dumps([{
                "device.prop.key": "volt",
                "device.prop.ts": "2026-03-26 11:27:19.493",
                "device.prop.value": "220",
            }]),
        }

    def test_graph_binding_and_legacy_device_repair(self):
        self.task.products[self.message["productKey"]].graphId = "g1"
        configs, _ = prepare(self.task, self.message)
        config = next(iter(configs.values()))
        legacy = dict(config, deviceInstanceId="kg-1", deviceName="KG name", timeseriesNodeId="ts-1")
        bound = dict(config, graphDeviceId="kg-1", timeseriesNodeId="ts-1")
        service = Service(None)
        service.post = Mock(side_effect=[[legacy], [bound], [bound], [dict(legacy, dataSourceId="other")]])
        service.request = Mock()
        service.ensure_sequence(config)
        service.ensure_sequence(config)
        with self.assertRaises(ServiceError):
            service.ensure_sequence(config)
        service.request.assert_called_once_with("PUT", "/api/timeseries/instances",
                                                 dict(config, deviceName="KG name"))

    def test_complete_sample_mapping(self):
        values = {"double": "28.16", "int64": 1, "bool": False, "string": "V1.1"}
        product = self.task.products[self.message["productKey"]]
        properties = [{
            "device.prop.key": key,
            "device.prop.ts": "2026-03-26 11:27:19.493",
            "device.prop.value": values[attribute.dataType],
        } for key, attribute in product.attributes.items()]
        configs, points = prepare(self.task, dict(self.message, properties=properties))
        self.assertEqual(len(configs), 17)
        self.assertEqual(len(points), 17)
        self.assertEqual(len({item["deviceInstanceId"] for item in configs.values()}), 1)

    def test_report_uses_property_time_and_stable_sequence(self):
        self.message["dataTime"] = "2027-01-01 00:00:00"
        config, points = prepare(self.task, self.message)
        self.assertEqual(points[0]["time"], 1774495639493)
        self.assertEqual(points[0]["doubleValue"], 220)
        self.message["deviceName"] = "Renamed"
        self.assertEqual(prepare(self.task, self.message)[1], points)
        self.assertEqual(next(iter(config.values()))["deviceKey"], self.message["deviceKey"])

    def test_unconfigured_or_bad_values_rejected(self):
        message = dict(self.message, productKey="unknown")
        with self.assertRaises(InvalidMessage):
            prepare(self.task, message)
        props = json.loads(self.message["properties"])
        props[0]["device.prop.value"] = "NaN"
        with self.assertRaises(InvalidMessage):
            prepare(self.task, dict(self.message, properties=props))

    def test_fastapi_routes_to_service_in_order(self):
        paths = []

        def respond(request):
            paths.append(request.url.path)
            data = [] if request.url.path.endswith("/query") else "1"
            return httpx.Response(200, json={"success": True, "data": data})

        with httpx.Client(transport=httpx.MockTransport(respond), base_url="http://service") as upstream:
            with patch("main.load_task", return_value=self.task), patch(
                "main.service_session", return_value=nullcontext(Service(upstream))
            ), patch.dict(os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}):
                with TestClient(app) as client:
                    route = "/api/timeseries/kafka/ingest"
                    self.assertGreaterEqual(client.post(route, json=self.message).status_code, 400)
                    response = client.post(route, json=self.message,
                                           headers={"Authorization": "Bearer test-token"})
        self.assertEqual(response.json(), {"success": True, "storedPoints": 1})
        self.assertEqual(paths, ["/api/timeseries/instances/query", "/api/timeseries/instances",
                                 "/api/timeseries/data/ingest/confirmed"])

    def test_task_windows_and_event_evidence(self):
        upstream = Mock()
        upstream.request.return_value = {"semanticContext": {"windowStartMs": 123}}
        with patch("main.load_task", return_value=self.task), patch(
            "main.service_session", return_value=nullcontext(upstream)
        ), patch.dict(os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}), TestClient(app) as client:
            for route, body in [
                ("forecast-tasks", {"runIntervalSeconds": 60, "modelKey": "DLinear"}),
                ("anomaly-tasks", {"runIntervalSeconds": 120, "historyStartTime": "2026-01-01T00:00:00",
                                   "historyEndTime": "2026-01-02T00:00:00"}),
                ("events/detail", {"eventId": "e"}),
            ]:
                path = "/api/timeseries/" + route
                response = client.post(path, json=dict(body, projectId="other"),
                                       headers={"Authorization": "Bearer test-token"})
                upstream.request.assert_called_with("POST", path, dict(body, projectId=self.task.projectId))
                self.assertEqual(response.json()["data"], upstream.request.return_value)

    def test_device_detail_and_manual_routes_are_project_scoped(self):
        def respond(request):
            body = json.loads(request.content)
            self.assertEqual(body["projectId"], self.task.projectId)
            expected = {
                "/instances/query": [{"sequenceId": "s1", "deviceInstanceId": "d1"}],
                "/forecast-tasks/query": [{"forecastObjects": ["s1"]}, {"forecastObjects": ["other"]}],
                "/anomaly-tasks/query": [{"sequenceIds": ["s1"]}],
                "/events/query": [{"eventId": "e1"}],
                "/forecast-tasks/run": {"taskId": "f1", "status": "queued"},
            }
            suffix = request.url.path.removeprefix("/api/timeseries")
            if suffix == "/events/query":
                self.assertEqual(body["relatedSequences"], ["s1"])
            return httpx.Response(200, json={"success": True, "data": expected[suffix]})

        with httpx.Client(transport=httpx.MockTransport(respond), base_url="http://service") as upstream:
            with patch("main.load_task", return_value=self.task), patch(
                "main.service_session", side_effect=lambda: nullcontext(Service(upstream))
            ), patch.dict(os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}):
                with TestClient(app, headers={"Authorization": "Bearer test-token"}) as client:
                    detail = client.get("/api/timeseries/devices/d1").json()["data"]
                    self.assertEqual(len(detail["forecastTasks"]), 1)
                    self.assertEqual(detail["events"], [{"eventId": "e1"}])
                    run = client.post("/api/timeseries/forecast-tasks/run",
                                      json={"taskId": "f1", "projectId": "other"})
                    self.assertEqual(run.json()["data"]["status"], "queued")

    def test_separate_device_queries(self):
        service = Mock()
        path = "/api/timeseries/devices/d1"
        with patch("main.load_task", return_value=self.task), patch(
            "main.service_session", side_effect=lambda: nullcontext(service)
        ), patch.dict(os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}), TestClient(app) as client:
            self.assertIn(client.get(path + "/tasks").status_code, (401, 403))
            client.headers["Authorization"] = "Bearer test-token"
            sequences = [{"sequenceId": "s1"}]
            service.post.side_effect = [
                sequences, [{"taskId": "f1", "featureSequenceIds": ["s1"]}, {"taskId": "other"}],
                [{"taskId": "a1", "sequenceIds": ["s1"]}], sequences, [{"eventId": "e1"}],
            ]
            tasks = client.get(path + "/tasks").json()["data"]
            self.assertEqual(tasks["deviceInstanceId"], "d1")
            self.assertEqual([t["taskId"] for t in tasks["forecastTasks"]], ["f1"])
            self.assertEqual([t["taskId"] for t in tasks["anomalyTasks"]], ["a1"])
            self.assertNotIn("events", tasks)
            self.assertEqual(client.get(path + "/events").json()["data"],
                             {"deviceInstanceId": "d1", "events": [{"eventId": "e1"}]})
            self.assertEqual([c.args[0] for c in service.post.call_args_list], [
                "/api/timeseries/" + name + "/query" for name in
                ("instances", "forecast-tasks", "anomaly-tasks", "instances", "events")])
            for call in service.post.call_args_list:
                self.assertEqual(call.args[1]["projectId"], self.task.projectId)
            self.assertEqual(service.post.call_args.args[1]["relatedSequences"], ["s1"])
            service.post.side_effect = None
            service.post.return_value = []
            self.assertEqual(client.get(path + "/events").status_code, 404)
            with patch("main.managed_devices", return_value=[{"id": "d1"}]):
                self.assertEqual(client.get(path + "/events").json()["data"]["events"], [])
                self.assertEqual(client.get(path + "/tasks").json()["data"]["forecastTasks"], [])
            self.assertEqual(service.post.call_count, 8)

    def test_preconfigured_products_route_identical_device_keys(self):
        product = self.task.products[self.message["productKey"]]
        config = self.task.model_dump(exclude={"projectId", "products"})
        config["productKeys"] = ["p1", "p2"]
        service = Mock()
        service.post.return_value = "1"
        with patch("main.load_task", return_value=self.task), patch(
            "management.load_task", return_value=self.task
        ), patch("catalog.load_task", return_value=self.task), patch.dict(
            os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}
        ), TestClient(app, headers={"Authorization": "Bearer test-token"}) as client:
            for key in config["productKeys"]:
                body = dict(product.model_dump(), name=key, graphId="graph-" + key,
                            ontologyObjectId="object-" + key, ontologyVersionId="v1")
                self.assertEqual(client.post("/api/timeseries/super-tables/" + key, json=body).status_code, 201)
            self.assertEqual(client.post("/api/timeseries/kafka/tasks/multi", json=config).status_code, 201)
            task = task_for("multi")
            for key in ("p1", "p2", "p1"):
                ingest_for_task(service, task, "multi", dict(self.message, productKey=key))
            configs = [call.args[0] for call in service.ensure_sequence.call_args_list]
            self.assertEqual([row["graphId"] for row in configs], ["graph-p1", "graph-p2", "graph-p1"])
            self.assertEqual(configs[0]["deviceInstanceId"], configs[2]["deviceInstanceId"])
            self.assertNotEqual(configs[0]["deviceInstanceId"], configs[1]["deviceInstanceId"])
            with database(task.projectId) as store:
                self.assertCountEqual([d["productKey"] for d in store.list("device")], ["p1", "p2"])

    def test_kafka_connection_format(self):
        config = self.task.model_dump(include={
            "brokers", "topic", "groupId", "offset", "securityProtocol", "saslMechanism",
        })
        with patch.dict(os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}):
            with TestClient(app, headers={"Authorization": "Bearer test-token"}) as client:
                route = "/api/timeseries/kafka/task/validate"
                self.assertEqual(client.post(route, json=config).json(), {"valid": True})
                config["brokers"] = ["localhost:99999"]
                self.assertEqual(client.post(route, json=config).status_code, 422)

    def test_managed_device_super_table_and_multiple_kafka_tasks(self):
        product_key = self.message["productKey"]
        product = self.task.products[product_key].model_dump()
        config = self.task.model_dump(exclude={"projectId", "products"})
        config["productKeys"] = [product_key]
        table = f"/api/timeseries/super-tables/{product_key}"
        api = "/api/timeseries"
        with patch("main.load_task", return_value=self.task), patch(
            "management.load_task", return_value=self.task
        ), patch("catalog.load_task", return_value=self.task), patch(
            "main.service_session", side_effect=lambda: nullcontext(Mock())
        ), patch.dict(
            os.environ, {"TIMESERIES_FASTAPI_TOKEN": "test-token"}
        ):
            with TestClient(app, headers={"Authorization": "Bearer test-token"}) as client:
                ontology = {**product, "name": "已发布", "ontologyVersionId": "v1",
                            "ontologyObjectId": "o1"}
                publication = api + "/super-tables/ontology-product/from-ontology"
                self.assertEqual(client.post(publication, json=ontology).status_code, 200)
                self.assertEqual(client.post(publication, json=ontology).status_code, 200)
                self.assertEqual(client.post(publication, json={**ontology, "name": "changed"}).status_code, 409)
                self.assertEqual(client.post(table, json={**product, "name": "充电桩",
                                        "tags": {"site": "string"}}).status_code, 201)
                self.assertEqual(client.post(api + "/kafka/tasks/alpha", json=config).status_code, 201)
                other = {**config, "groupId": "second-group", "dataSourceId": "second-source"}
                self.assertEqual(client.post(api + "/kafka/tasks/beta", json=other).status_code, 201)
                self.assertEqual(len(client.get(api + "/kafka/tasks").json()["data"]), 2)
                self.assertEqual(client.delete(table).status_code, 409)
                device = {"taskId": "alpha", "productKey": product_key, "deviceKey": "d1",
                          "name": "桩一", "tags": {"site": "北京"}}
                created = client.post(api + "/devices", json=device)
                self.assertEqual(created.status_code, 201)
                path = api + "/devices/" + created.json()["data"]["id"]
                self.assertEqual(client.put(path, json={**device, "name": "新名字"}).status_code, 200)
                device_id = created.json()["data"]["id"]
                sequence = {"deviceInstanceId": device_id, "sequenceId": "s1", "graphId": "g1"}
                with patch("main.project_request", return_value=[sequence]):
                    tree = client.get(api + "/table-tree?unboundDevices=true").json()["data"]
                    self.assertEqual(tree[0]["children"][0]["displayName"], "新名字")
                    sequence.update(graphDeviceId="kg1", graphDeviceName="图谱名称")
                    self.assertEqual(client.get(api + "/table-tree?unboundDevices=true").json()["data"], [])
                    tree = client.get(api + "/table-tree", params={"keyword": "图谱"}).json()["data"]
                    self.assertEqual(tree[0]["children"][0]["deviceInstanceId"], device_id)
                with patch("main.read_service", side_effect=[[sequence], [], [], [{"forecastObjects": ["s1"]}], []]):
                    data = client.get(api + "/overview").json()["data"]
                    self.assertEqual(data["devices"][0]["displayName"], "图谱名称")
                    self.assertEqual(data["deviceCount"], 1)
                self.assertEqual(client.delete(api + "/kafka/tasks/alpha").status_code, 409)
                self.assertEqual(client.delete(api + "/kafka/tasks/beta").status_code, 200)
                service = Mock()
                service.post.return_value = "1"
                resolved = task_for("alpha")
                self.assertEqual(ingest_for_task(service, resolved, "alpha", self.message), 1)
                with database(self.task.projectId) as store:
                    self.assertEqual(len(store.list("device")), 2)
                self.assertEqual(client.put(api + "/kafka/tasks/alpha",
                                           json={**config, "enabled": False}).status_code, 200)
                self.assertEqual(client.post(api + "/kafka/ingest?taskId=alpha",
                                             json=self.message).status_code, 409)


    def test_consumer_commits_only_after_full_confirmation(self):
        for count in ("1", "0"):
            with self.subTest(count=count):
                consumer = Mock()
                record = Mock()
                record.error.return_value = None
                record.value.return_value = json.dumps(self.message).encode()
                consumer.commit.return_value = []
                consumer.poll.side_effect = [record, KeyboardInterrupt()]
                service = Mock()
                service.post.return_value = count
                with self.assertRaises(KeyboardInterrupt if count == "1" else ServiceError):
                    consume(consumer, self.task, lambda: nullcontext(service))
                if count == "1":
                    consumer.commit.assert_called_once_with(message=record, asynchronous=False)
                else:
                    consumer.commit.assert_not_called()
                consumer.close.assert_called_once()

    def test_kafka_uses_explicit_secret_and_manual_commit(self):
        with patch.dict(os.environ, {"TIMESERIES_KAFKA_SECRET_KEY": "test-secret"}):
            config = consumer_config(self.task)
        self.assertEqual(config["sasl.username"], self.task.groupId)
        self.assertEqual(config["sasl.password"], "test-secret")
        self.assertFalse(config["enable.auto.commit"])


if __name__ == "__main__":
    unittest.main()
