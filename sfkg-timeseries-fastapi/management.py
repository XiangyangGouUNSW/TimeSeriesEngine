import os
from typing import Annotated

from fastapi import APIRouter, Path

from catalog import CatalogError, Device, KafkaTask, SuperTable, database, KEY_PATTERN
from ingest import load_task, stable_id

router = APIRouter(prefix="/api/timeseries")
CatalogId = Annotated[str, Path(pattern=KEY_PATTERN)]
ProductKey = Annotated[str, Path(min_length=1, max_length=128)]


def save(kind, key, body, create):
    base = load_task()
    with database(base.projectId) as catalog:
        if kind == "task":
            allowed = set(os.environ.get("TIMESERIES_KAFKA_ALLOWED_BROKERS",
                                        ",".join(base.brokers)).split(","))
            if not set(body.brokers).issubset({item.strip() for item in allowed}):
                raise CatalogError(422, "Broker is outside the deployment allowlist")
            for product in body.productKeys:
                catalog.get("super table", product)
            for other in catalog.list(kind):
                if other["id"] == key:
                    continue
                if other["dataSourceId"] == body.dataSourceId:
                    raise CatalogError(409, "dataSourceId must be unique in the project")
                if (other["groupId"], other["topic"]) == (body.groupId, body.topic):
                    raise CatalogError(409, "Group and topic already assigned")
            if not create:
                old = catalog.get(kind, key)
                if old["dataSourceId"] != body.dataSourceId:
                    raise CatalogError(409, "dataSourceId is immutable")
                if any(d["taskId"] == key and d["productKey"] not in body.productKeys
                       for d in catalog.list("device")):
                    raise CatalogError(409, "Existing devices use the product")
        elif kind == "device":
            task = catalog.get("task", body.taskId)
            table = catalog.get("super table", body.productKey)
            if body.productKey not in task["productKeys"]:
                raise CatalogError(422, "Product is not assigned to task")
            types = {"string": (str,), "int64": (int,), "double": (float, int), "bool": (bool,)}
            if any(type(value) not in types.get(table["tags"].get(tag), ())
                   for tag, value in body.tags.items()):
                raise CatalogError(422, "Undeclared or invalid tag")
        elif not create:
            original = catalog.get(kind, key)
            if any(key in task["productKeys"] for task in catalog.list("task")):
                for attribute, old in original["attributes"].items():
                    new = body.attributes.get(attribute)
                    if new is None or (new.categoryId, new.dataType, new.seriesKind) != (
                            old["categoryId"], old["dataType"], old["seriesKind"]):
                        raise CatalogError(409, "Existing sequence definitions are in use")
        return {"success": True, "data": catalog.save(kind, key, body, create)}


def read(kind, key=None):
    with database(load_task().projectId) as catalog:
        data = catalog.get(kind, key) if key is not None else catalog.list(kind)
        return {"success": True, "data": dict(data, id=key) if key is not None else data}


def delete(kind, key):
    with database(load_task().projectId) as catalog:
        if kind == "super table" and any(key in t["productKeys"] for t in catalog.list("task")):
            raise CatalogError(409, "Super table is referenced by a Kafka task")
        if kind == "task" and any(d["taskId"] == key for d in catalog.list("device")):
            raise CatalogError(409, "Task has devices")
        catalog.delete(kind, key)
    return {"success": True}


@router.get("/super-tables")
def tables(keyword: str = "", unbound: bool = False):
    rows = read("super table")["data"]
    return {"success": True, "data": [r for r in rows
            if (not unbound or not r.get("ontologyObjectId"))
            and any(keyword.casefold() in r[field].casefold() for field in ("id", "name"))]}


@router.get("/super-tables/{key}")
def table(key: ProductKey):
    return read("super table", key)


@router.post("/super-tables/{key}", status_code=201)
def create_table(key: ProductKey, body: SuperTable):
    return save("super table", key, body, True)


@router.put("/super-tables/{key}")
def update_table(key: ProductKey, body: SuperTable):
    return save("super table", key, body, False)


@router.delete("/super-tables/{key}")
def delete_table(key: ProductKey):
    return delete("super table", key)


@router.get("/kafka/tasks")
def tasks():
    return read("task")


@router.get("/kafka/tasks/{key}")
def task(key: CatalogId):
    return read("task", key)


@router.post("/kafka/tasks/{key}", status_code=201)
def create_task(key: CatalogId, body: KafkaTask):
    return save("task", key, body, True)


@router.put("/kafka/tasks/{key}")
def update_task(key: CatalogId, body: KafkaTask):
    return save("task", key, body, False)


@router.delete("/kafka/tasks/{key}")
def delete_task(key: CatalogId):
    return delete("task", key)


def device_id(body, source):
    return "kafka-device-" + stable_id(load_task().projectId, source, body.productKey, body.deviceKey)


@router.post("/devices", status_code=201)
def create_device(body: Device):
    with database(load_task().projectId) as catalog:
        source = catalog.get("task", body.taskId)["dataSourceId"]
    return save("device", device_id(body, source), body, True)


@router.put("/devices/{key}")
def update_device(key: CatalogId, body: Device):
    with database(load_task().projectId) as catalog:
        current = catalog.get("device", key)
        if any(current[field] != getattr(body, field) for field in ("taskId", "productKey", "deviceKey")):
            raise CatalogError(409, "Device identity is immutable")
    return save("device", key, body, False)


@router.post("/super-tables/{key}/from-ontology")
def ontology_published(key: ProductKey, body: SuperTable):
    if not body.ontologyVersionId or not body.ontologyObjectId:
        raise CatalogError(422, "Published version and object IDs are required")
    with database(load_task().projectId) as catalog:
        try:
            existing = catalog.get("super table", key)
        except CatalogError as error:
            if error.status != 404:
                raise
            return {"success": True, "data": catalog.save("super table", key, body, True)}
        if existing == body.model_dump():
            return {"success": True, "data": dict(existing, id=key)}
        raise CatalogError(409, "Existing super table differs from the published definition")
