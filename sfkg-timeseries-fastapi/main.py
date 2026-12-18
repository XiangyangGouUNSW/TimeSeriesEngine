import os
import secrets
import re
import tempfile
from pathlib import Path
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, field_validator

from catalog import CatalogError, database, ingest_for_task, task_for
from management import router as management_router

from ingest import InvalidMessage, ServiceError, ingest, load_task, service_session


app = FastAPI(title="时序数据接入")
bearer = HTTPBearer()


def authorize(credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    expected = os.environ.get("TIMESERIES_FASTAPI_TOKEN")
    if not expected:
        raise HTTPException(503, "API token is not configured")
    if not secrets.compare_digest(expected.encode(), credentials.credentials.encode()):
        raise HTTPException(403, "Invalid API token")


app.include_router(management_router, dependencies=[Depends(authorize)])


@app.exception_handler(CatalogError)
async def catalog_error(request: Request, error: CatalogError):
    return JSONResponse(status_code=error.status, content={"detail": str(error)})


def managed_devices():
    with database(load_task().projectId) as catalog:
        return catalog.list("device")


class HistoryQuery(BaseModel):
    sequenceIds: list[str] = Field(min_length=1)
    startTime: str
    endTime: str


@app.get("/api/timeseries/kafka/task", dependencies=[Depends(authorize)])
def kafka_task():
    task = load_task()
    return task.model_dump(exclude={"products"})


@app.post("/api/timeseries/kafka/ingest", dependencies=[Depends(authorize)])
def ingest_message(message: dict, taskId: str | None = None):
    try:
        with service_session() as service:
            count = (ingest(service, load_task(), message) if taskId is None
                     else ingest_for_task(service, task_for(taskId), taskId, message))
    except InvalidMessage as error:
        raise HTTPException(422, str(error)) from error
    except ServiceError as error:
        raise HTTPException(502, str(error)) from error
    return {"success": True, "storedPoints": count}


@app.post("/api/timeseries/data/history/query", dependencies=[Depends(authorize)])
def history(query: HistoryQuery):
    try:
        with service_session() as service:
            result = service.post("/api/timeseries/data/history/query", {
                **query.model_dump(),
                "projectId": load_task().projectId,
            })
    except ServiceError as error:
        raise HTTPException(502, str(error)) from error
    return {"success": True, "data": result}


def project_request(method, path, body):
    try:
        with service_session() as service:
            return service.request(method, path, {
                **body,
                "projectId": load_task().projectId,
            })
    except ServiceError as error:
        raise HTTPException(502, str(error)) from error


def service_route(method, path):
    def endpoint(body: dict):
        return {"success": True, "data": project_request(method, path, body)}

    return endpoint


# Explicit routes keep unrelated Java endpoints outside the public API.
SERVICE_PREFIX = "/api/timeseries"
for suffix, methods in {
    "/instances": ("POST", "PUT"),
    "/instances/query": ("POST",),
    "/semantic/categories": ("POST", "PUT"),
    "/semantic/categories/query": ("POST",),
    "/semantic/categories/status": ("PATCH",),
    "/semantic/constraints": ("POST", "PUT"),
    "/semantic/constraints/query": ("POST",),
    "/semantic/constraints/groups/query": ("POST",),
    "/semantic/constraints/batch": ("POST",),
    "/semantic/constraints/status": ("PATCH",),
    "/forecast-tasks": ("POST", "PUT"),
    "/forecast-tasks/query": ("POST",),
    "/forecast-tasks/run": ("POST",),
    "/forecast-tasks/status": ("PATCH",),
    "/anomaly-tasks": ("POST", "PUT"),
    "/anomaly-tasks/query": ("POST",),
    "/anomaly-tasks/run": ("POST",),
    "/anomaly-tasks/status": ("PATCH",),
    "/events/detail": ("POST",),
}.items():
    for method in methods:
        path = SERVICE_PREFIX + suffix
        app.add_api_route(path, service_route(method, path), methods=[method],
                          dependencies=[Depends(authorize)],
                          name=f"{method} {suffix.strip('/').replace('/', '_')}")


def read_service(service, suffix, **query):
    return service.post(SERVICE_PREFIX + suffix, {**query, "projectId": load_task().projectId})


@app.get("/api/timeseries/devices", dependencies=[Depends(authorize)])
def devices(keyword: str = "", unbound: bool = False):
    rows = project_request("POST", SERVICE_PREFIX + "/instances/query", {})
    return {"success": True, "data": device_cards(rows, keyword, unbound)}


def device_cards(rows, keyword="", unbound=False):
    grouped = {row["id"]: {**row, "deviceInstanceId": row["id"],
                            "deviceKeys": [row["deviceKey"]], "deviceNames": [row["name"]],
                            "sequences": []} for row in managed_devices()}
    for row in rows:
        device_id = row.get("deviceInstanceId")
        if not device_id:
            continue
        device = grouped.setdefault(device_id, {"deviceInstanceId": device_id, "deviceKeys": [],
                                               "deviceNames": [], "sequences": []})
        device["sequences"].append(row)
        for key, field in (("deviceKey", "deviceKeys"), ("deviceName", "deviceNames")):
            value = row.get(key)
            if value and value not in device[field]:
                device[field].append(value)
    search = keyword.casefold()
    cards = []
    for device in grouped.values():
        if unbound and (device.get("ontologyInstanceId") or any(
                row.get("graphDeviceId") or row.get("timeseriesNodeId") for row in device["sequences"])):
            continue
        names = device["deviceNames"]
        device["displayName"] = next(
            (row["graphDeviceName"] for row in device["sequences"] if row.get("graphDeviceName")),
            names[0] if names else device["deviceInstanceId"])
        if any(search in value.casefold() for value in (
                device["deviceInstanceId"], device["displayName"], *device["deviceKeys"], *names)):
            cards.append(device)
    return cards


@app.get("/api/timeseries/table-tree", dependencies=[Depends(authorize)])
def table_tree(keyword: str = "", unboundTables: bool = False, unboundDevices: bool = False):
    with database(load_task().projectId) as catalog:
        tables = catalog.list("super table")
    rows = project_request("POST", SERVICE_PREFIX + "/instances/query", {})
    children = {}
    for card in device_cards(rows, unbound=unboundDevices):
        children.setdefault(card.get("productKey"), []).append(card)
    nodes = []
    search = keyword.casefold()
    for table in tables:
        if unboundTables and table.get("ontologyObjectId"):
            continue
        devices = children.get(table["id"], [])
        if search not in table["name"].casefold() and search not in table["id"].casefold():
            devices = [d for d in devices if any(search in v.casefold() for v in (
                d["deviceInstanceId"], d["displayName"], *d["deviceKeys"], *d["deviceNames"]))]
            if not devices:
                continue
        if devices or not unboundDevices:
            nodes.append({**table, "children": devices})
    return {"success": True, "data": nodes}


def device_data(device_id: str, section: Literal["detail", "tasks", "events"]):
    try:
        with service_session() as service:
            sequences = read_service(service, "/instances/query", deviceInstanceId=device_id)
            metadata = {}
            if not sequences or section == "detail":
                metadata = next((row for row in managed_devices() if row["id"] == device_id), {})
            if not sequences and not metadata:
                raise HTTPException(404, "Device not found")
            ids = {row["sequenceId"] for row in sequences}
            data = {"deviceInstanceId": device_id}
            if section == "detail":
                data.update(metadata, sequences=sequences)
            if section in ("detail", "tasks"):
                forecasts = read_service(service, "/forecast-tasks/query") if ids else []
                anomalies = read_service(service, "/anomaly-tasks/query") if ids else []
                data["forecastTasks"] = [
                    task for task in forecasts
                    if ids.intersection(task.get("forecastObjects") or [])
                    or ids.intersection(task.get("featureSequenceIds") or [])
                ]
                data["anomalyTasks"] = [
                    task for task in anomalies if ids.intersection(task.get("sequenceIds") or [])
                ]
            if section in ("detail", "events"):
                data["events"] = read_service(service, "/events/query", relatedSequences=sorted(ids)) if ids else []
    except ServiceError as error:
        raise HTTPException(502, str(error)) from error
    return {"success": True, "data": data}


@app.get("/api/timeseries/devices/{device_id}", dependencies=[Depends(authorize)])
def device_detail(device_id: str):
    return device_data(device_id, "detail")


@app.get("/api/timeseries/devices/{device_id}/tasks", dependencies=[Depends(authorize)])
def device_tasks(device_id: str):
    return device_data(device_id, "tasks")


@app.get("/api/timeseries/devices/{device_id}/events", dependencies=[Depends(authorize)])
def device_events(device_id: str):
    return device_data(device_id, "events")


@app.post("/api/timeseries/events/query", dependencies=[Depends(authorize)])
def event_query(body: dict):
    query = dict(body)
    device = query.pop("deviceName", None)
    if device is not None:
        sequences = project_request("POST", SERVICE_PREFIX + "/instances/query", {"deviceName": device})
        matches = [row["id"] for row in managed_devices() if row["name"] == device]
        for device_id in matches:
            sequences.extend(project_request("POST", SERVICE_PREFIX + "/instances/query",
                                             {"deviceInstanceId": device_id}))
        ids = {row["sequenceId"] for row in sequences}
        requested = query.get("relatedSequences")
        if requested:
            if not isinstance(requested, list) or not all(isinstance(item, str) for item in requested):
                raise HTTPException(422, "relatedSequences must be an array of sequence IDs")
            ids.intersection_update(requested)
        if not ids:
            return {"success": True, "data": []}
        query["relatedSequences"] = sorted(ids)
    return {"success": True, "data": project_request("POST", SERVICE_PREFIX + "/events/query", query)}


class KafkaConnection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    brokers: list[str] = Field(min_length=1)
    topic: str = Field(min_length=1)
    groupId: str = Field(min_length=1)
    offset: Literal["earliest", "latest"] = "earliest"
    securityProtocol: Literal["SASL_SSL", "SASL_PLAINTEXT"]
    saslMechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"]

    @field_validator("brokers")
    @classmethod
    def check_brokers(cls, values):
        for address in values:
            if not re.fullmatch(r"(?:[a-zA-Z0-9.-]+|\[[0-9a-fA-F:]+\]):[0-9]{1,5}", address):
                raise ValueError("broker must be host:port")
            if not 1 <= int(address.rsplit(":", 1)[1]) <= 65535:
                raise ValueError("invalid broker port")
        return values


@app.post("/api/timeseries/kafka/task/validate", dependencies=[Depends(authorize)])
def validate_kafka_task(connection: KafkaConnection):
    return {"valid": True}


@app.put("/api/timeseries/kafka/task", dependencies=[Depends(authorize)])
def update_kafka_task(connection: KafkaConnection):
    current = load_task()
    allowed = {value.strip() for value in os.environ.get(
        "TIMESERIES_KAFKA_ALLOWED_BROKERS", ",".join(current.brokers)
    ).split(",")}
    if not set(connection.brokers).issubset(allowed):
        raise HTTPException(422, "Broker is outside the deployment allowlist")
    task = current.model_copy(update=connection.model_dump())
    path = Path(os.environ["TIMESERIES_KAFKA_TASK"])
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
            temp_path = Path(output.name)
            output.write(task.model_dump_json(indent=2).encode())
        temp_path.replace(path)
    except OSError as error:
        raise HTTPException(503, "Could not save Kafka task configuration") from error
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return {"success": True, "workerRestartRequired": True}


@app.get("/api/timeseries/overview", dependencies=[Depends(authorize)])
def overview():
    try:
        with service_session() as service:
            sequences = read_service(service, "/instances/query")
            categories = read_service(service, "/semantic/categories/query")
            constraints = read_service(service, "/semantic/constraints/groups/query")
            forecasts = read_service(service, "/forecast-tasks/query")
            anomalies = read_service(service, "/anomaly-tasks/query")
    except ServiceError as error:
        raise HTTPException(502, str(error)) from error
    sequence_ids = set()
    for task in forecasts:
        sequence_ids.update(task.get("forecastObjects") or [])
        sequence_ids.update(task.get("featureSequenceIds") or [])
    for task in anomalies:
        sequence_ids.update(task.get("sequenceIds") or [])
    device_ids = {row["deviceInstanceId"] for row in sequences
                  if row.get("deviceInstanceId") and row.get("sequenceId") in sequence_ids}
    return {"success": True, "data": {
        "devices": [card for card in device_cards(sequences) if card["deviceInstanceId"] in device_ids],
        "deviceCount": len(device_ids),
        "deviceIds": sorted(device_ids),
        "categories": categories,
        "constraintGroups": constraints,
        "forecastTasks": forecasts,
        "anomalyTasks": anomalies,
    }}
