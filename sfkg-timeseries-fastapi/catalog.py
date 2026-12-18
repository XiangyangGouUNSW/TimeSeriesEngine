import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import re

from ingest import Product, Task, load_task

KEY_PATTERN = r"^[A-Za-z0-9_-]{1,128}$"


class SuperTable(Product):
    name: str = Field(min_length=1)
    ontologyVersionId: str | None = None
    ontologyObjectId: str | None = None
    timestampColumn: str = Field(default="time", min_length=1)
    tags: dict[str, Literal["string", "int64", "double", "bool"]] = Field(default_factory=dict)


class Device(BaseModel):
    model_config = ConfigDict(extra="forbid")
    taskId: str = Field(pattern=KEY_PATTERN)
    productKey: str = Field(min_length=1)
    deviceKey: str = Field(min_length=1)
    name: str = Field(min_length=1)
    tags: dict[str, str | int | float | bool] = Field(default_factory=dict)
    ontologyInstanceId: str | None = None


class KafkaTask(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dataSourceId: str = Field(pattern=KEY_PATTERN)
    brokers: list[str] = Field(min_length=1)
    topic: str = Field(min_length=1)
    groupId: str = Field(min_length=1)
    offset: Literal["earliest", "latest"] = "earliest"
    securityProtocol: Literal["SASL_SSL", "SASL_PLAINTEXT"]
    saslMechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"]
    sourceTimeZone: str
    productKeys: list[str] = Field(min_length=1)
    enabled: bool = True

    @field_validator("sourceTimeZone")
    @classmethod
    def timezone_exists(cls, value):
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise ValueError("Unknown time zone") from error
        return value

    @field_validator("brokers")
    @classmethod
    def broker_addresses(cls, values):
        for address in values:
            if not re.fullmatch(r"(?:[a-zA-Z0-9.-]+|\[[0-9a-fA-F:]+\]):[0-9]{1,5}", address):
                raise ValueError("broker must be host:port")
            if not 1 <= int(address.rsplit(":", 1)[1]) <= 65535:
                raise ValueError("invalid broker port")
        return values


class CatalogError(ValueError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


@contextmanager
def database(project_id):
    path = Path(os.environ.get("TIMESERIES_CATALOG_DB", "catalog.local.sqlite3"))
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS catalog (
            project TEXT NOT NULL, kind TEXT NOT NULL, id TEXT NOT NULL, body TEXT NOT NULL,
            PRIMARY KEY(project,kind,id))""")
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield Catalog(conn, project_id)
        except BaseException:
            conn.rollback()
            raise
        else:
            conn.commit()


class Catalog:
    def __init__(self, conn, project_id):
        self.conn = conn
        self.project_id = project_id

    def list(self, kind):
        rows = self.conn.execute(
            "SELECT id,body FROM catalog WHERE project=? AND kind=? ORDER BY id",
            (self.project_id, kind))
        return [dict(json.loads(body), id=key) for key, body in rows]

    def get(self, kind, key):
        row = self.conn.execute(
            "SELECT body FROM catalog WHERE project=? AND kind=? AND id=?",
            (self.project_id, kind, key)).fetchone()
        if row is None:
            raise CatalogError(404, f"{kind} not found")
        return json.loads(row[0])

    def save(self, kind, key, body, create):
        if create:
            try:
                self.conn.execute("INSERT INTO catalog VALUES (?,?,?,?)",
                                  (self.project_id, kind, key, body.model_dump_json()))
            except sqlite3.IntegrityError as error:
                raise CatalogError(409, f"{kind} already exists") from error
        else:
            self.get(kind, key)
            self.conn.execute("UPDATE catalog SET body=? WHERE project=? AND kind=? AND id=?",
                              (body.model_dump_json(), self.project_id, kind, key))
        return dict(body.model_dump(), id=key)

    def delete(self, kind, key):
        self.get(kind, key)
        self.conn.execute("DELETE FROM catalog WHERE project=? AND kind=? AND id=?",
                          (self.project_id, kind, key))

    def task(self, key):
        config = KafkaTask.model_validate(self.get("task", key))
        if not config.enabled:
            raise CatalogError(409, "Kafka task is disabled")
        products = {
            item: Product.model_validate({
                field: value for field, value in self.get("super table", item).items()
                if field in Product.model_fields
            }) for item in config.productKeys
        }
        return Task(projectId=self.project_id, products=products,
                    **config.model_dump(exclude={"productKeys", "enabled"}))


def task_for(task_id):
    base = load_task()
    if task_id is None:
        return base
    with database(base.projectId) as catalog:
        return catalog.task(task_id)


def ingest_for_task(service, task, task_id, message):
    from ingest import prepare, write_points

    configs, points = prepare(task, message)
    if task_id is not None:
        first = next(iter(configs.values()))
        key = first["deviceInstanceId"]
        with database(task.projectId) as catalog:
            if catalog.task(task_id) != task:
                raise CatalogError(409, "Kafka task configuration changed; restart the consumer")
            try:
                catalog.get("device", key)
            except CatalogError as error:
                if error.status != 404:
                    raise
                catalog.save("device", key, Device(
                    taskId=task_id, productKey=message["productKey"],
                    deviceKey=message["deviceKey"], name=message["deviceName"],
                ), True)
    return write_points(service, task, configs, points)
