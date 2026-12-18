import hashlib
import json
import math
import os
import re
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field


class Attribute(BaseModel):
    model_config = ConfigDict(extra="forbid")

    categoryId: str = Field(min_length=1)
    dataType: Literal["double", "int64", "bool", "string"]
    seriesKind: Literal["CONTINUOUS", "DISCRETE"]
    unit: str
    samplingIntervalMs: int = Field(gt=0)
    graphAttributeName: str | None = None


class Product(BaseModel):
    model_config = ConfigDict(extra="forbid")

    attributes: dict[str, Attribute] = Field(min_length=1)
    graphId: str | None = None


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid")

    projectId: str = Field(min_length=1)
    dataSourceId: str = Field(min_length=1)
    brokers: list[str] = Field(min_length=1)
    topic: str = Field(min_length=1)
    groupId: str = Field(min_length=1)
    offset: Literal["earliest", "latest"] = "earliest"
    securityProtocol: Literal["SASL_SSL", "SASL_PLAINTEXT"]
    saslMechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"]
    sourceTimeZone: str
    products: dict[str, Product] = Field(min_length=1)


def load_task():
    task = Task.model_validate_json(Path(os.environ["TIMESERIES_KAFKA_TASK"]).read_bytes())
    ZoneInfo(task.sourceTimeZone)
    return task


class InvalidMessage(ValueError):
    pass


class ServiceError(RuntimeError):
    pass


def required_text(obj, key):
    value = obj.get(key)
    if not isinstance(value, str) or not value.strip():
        raise InvalidMessage(f"Missing or invalid {key}")
    return value


def stable_id(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


def point_value(data_type, value):
    if data_type == "double" and type(value) in (int, float, str):
        try:
            number = float(value)
            if math.isfinite(number):
                return {"doubleValue": number}
        except (ValueError, OverflowError):
            pass
    if data_type == "int64":
        try:
            number = int(value) if type(value) is int or (
                isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+", value)
            ) else None
            if number is not None and -(2**63) <= number < 2**63:
                return {"int64Value": number}
        except ValueError:
            pass
    if data_type == "bool" and type(value) is bool:
        return {"boolValue": value}
    if data_type == "string" and isinstance(value, str):
        return {"stringValue": value}
    raise InvalidMessage(f"Invalid value for {data_type}")


def point_time(value, zone):
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=zone)
        elapsed = dt.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
        millis = elapsed // timedelta(milliseconds=1)
        if millis > 0:
            return millis
    except (ValueError, OverflowError):
        pass
    raise InvalidMessage("Invalid device.prop.ts")


def prepare(task, message):
    product_key = required_text(message, "productKey")
    device_key = required_text(message, "deviceKey")
    device_name = required_text(message, "deviceName")
    product = task.products.get(product_key)
    if product is None:
        raise InvalidMessage("Unconfigured productKey")
    properties = message.get("properties")
    if isinstance(properties, str):
        try:
            properties = json.loads(properties)
        except ValueError as error:
            raise InvalidMessage("Invalid properties JSON") from error
    if not isinstance(properties, list) or not properties:
        raise InvalidMessage("properties must contain measurements")

    prefix = (task.projectId, task.dataSourceId, product_key, device_key)
    device_id = "kafka-device-" + stable_id(*prefix)
    configs = {}
    points = []
    zone = ZoneInfo(task.sourceTimeZone)
    for prop in properties:
        if not isinstance(prop, dict):
            raise InvalidMessage("Invalid properties item")
        key = required_text(prop, "device.prop.key")
        attribute = product.attributes.get(key)
        if attribute is None:
            raise InvalidMessage(f"Unconfigured property {key}")
        sequence = "kafka-" + stable_id(*prefix, key)
        config = {
            "projectId": task.projectId,
            "sequenceId": sequence,
            "instanceName": sequence,
            "externalSequenceId": sequence,
            "categoryId": attribute.categoryId,
            "deviceInstanceId": device_id,
            "deviceKey": device_key,
            "deviceName": device_name,
            "dataSourceId": task.dataSourceId,
            "dataType": attribute.dataType,
            "seriesKind": attribute.seriesKind,
            "accessStatus": "ENABLE",
        }
        if product.graphId is not None:
            config.update(graphId=product.graphId, attributeName=attribute.graphAttributeName or key)
        else:
            config["attributeName"] = key
        configs[sequence] = config
        points.append({
            "sequenceId": sequence,
            "time": point_time(required_text(prop, "device.prop.ts"), zone),
            **point_value(attribute.dataType, prop.get("device.prop.value")),
        })
    return configs, points


class Service:
    def __init__(self, client):
        self.client = client

    def post(self, path, body=None):
        return self.request("POST", path, body)

    def request(self, method, path, body):
        try:
            response = self.client.request(method, path, json=body)
            response.raise_for_status()
            result = response.json()
            if isinstance(result, dict) and result.get("success") is True:
                return result.get("data")
        except (httpx.HTTPError, ValueError) as error:
            raise ServiceError(f"Service request failed at {path}") from error
        raise ServiceError(f"Service rejected request at {path}")

    def ensure_sequence(self, config):
        path = "/api/timeseries/instances"
        query = {key: config[key] for key in ("projectId", "sequenceId")}
        rows = self.post(path + "/query", query)
        if not rows:
            try:
                self.post(path, config)
                return
            except ServiceError:
                # A parallel consumer may have registered the same sequence.
                rows = self.post(path + "/query", query)
        # Older Java versions replaced the local ID when binding a graph device.
        # Repair only deterministic Kafka sequences with matching source and graph metadata.
        if len(rows) == 1:
            row = rows[0]
            old_id = row.get("deviceInstanceId")
            identity = ("projectId", "sequenceId", "externalSequenceId", "deviceKey", "dataSourceId",
                        "graphId", "attributeName", "categoryId", "dataType", "seriesKind")
            if (old_id and not old_id.startswith("kafka-device-") and not row.get("graphDeviceId")
                    and row.get("timeseriesNodeId") and config.get("graphId")
                    and config["deviceInstanceId"].startswith("kafka-device-")
                    and all(row.get(field) == config[field] for field in identity)):
                repaired = {key: row.get(key) for key in config}
                repaired["deviceInstanceId"] = config["deviceInstanceId"]
                self.request("PUT", path, repaired)
                rows = self.post(path + "/query", query)
        fields = ("sequenceId", "deviceKey", "deviceInstanceId", "categoryId", "dataType", "seriesKind")
        if len(rows) != 1 or any(rows[0].get(key) != config[key] for key in fields):
            raise ServiceError("Registered sequence does not match the device mapping")


@contextmanager
def service_session():
    with httpx.Client(base_url=os.environ["TIMESERIES_SERVICE_URL"], timeout=30) as http:
        service = Service(http)
        service.post("/api/auth/login", {
            "username": os.environ["TIMESERIES_SERVICE_USERNAME"],
            "password": os.environ["TIMESERIES_SERVICE_PASSWORD"],
        })
        try:
            response = http.get("/api/auth/csrf")
            response.raise_for_status()
            token = http.cookies.get("XSRF-TOKEN")
        except httpx.HTTPError as error:
            raise ServiceError("Could not obtain Service CSRF token") from error
        if not token:
            raise ServiceError("Service did not return a CSRF cookie")
        http.headers["X-XSRF-TOKEN"] = token
        yield service


def ingest(service, task, message):
    return write_points(service, task, *prepare(task, message))


def write_points(service, task, configs, points):
    for config in configs.values():
        service.ensure_sequence(config)
    count = service.post("/api/timeseries/data/ingest/confirmed", {
        "projectId": task.projectId,
        "points": points,
    })
    if count != str(len(points)):
        raise ServiceError("Service did not confirm every point")
    return len(points)
