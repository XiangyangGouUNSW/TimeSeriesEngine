"""SQLite 存储：规则表 + 检查记录表。

线程安全：单连接 + 锁（v0 访问量小，足够）。
"""
import json
import os
import sqlite3
import threading
import time
import uuid


def new_rule_id():
    return "rule_" + uuid.uuid4().hex[:12]


def new_check_id():
    return "chk_" + uuid.uuid4().hex[:12]


def now_ms():
    return int(time.time() * 1000)


class RuleStore:
    def __init__(self, db_path):
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._init_schema()

    def _init_schema(self):
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS rules (
                    rule_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    graph_id TEXT NOT NULL,
                    ontology_version_id TEXT,
                    name TEXT NOT NULL,
                    description TEXT,
                    sparql_text TEXT NOT NULL,
                    device_var TEXT,
                    mode TEXT NOT NULL DEFAULT 'BOTH',
                    data_missing_policy TEXT NOT NULL DEFAULT 'MISS',
                    min_interval_ms INTEGER NOT NULL DEFAULT 0,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    schedule_interval_ms INTEGER NOT NULL DEFAULT 0,
                    trigger_entities_json TEXT NOT NULL DEFAULT '[]',
                    trigger_relations_json TEXT NOT NULL DEFAULT '[]',
                    trigger_attributes_json TEXT NOT NULL DEFAULT '[]',
                    actions_json TEXT NOT NULL DEFAULT '[]',
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS checks (
                    check_id TEXT PRIMARY KEY,
                    rule_id TEXT NOT NULL,
                    project_id TEXT,
                    graph_id TEXT,
                    invoked_at_ms INTEGER NOT NULL,
                    trigger_json TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL,
                    device_iri TEXT,
                    entity_name TEXT,
                    select_rows_json TEXT NOT NULL DEFAULT '[]',
                    action_receipts_json TEXT NOT NULL DEFAULT '[]',
                    message TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_checks_rule
                    ON checks(rule_id, invoked_at_ms);
                """
            )
            # 老库迁移：补 schedule_interval_ms 列
            columns = {row["name"] for row in self._conn.execute(
                "PRAGMA table_info(rules)").fetchall()}
            if "schedule_interval_ms" not in columns:
                self._conn.execute(
                    "ALTER TABLE rules ADD COLUMN "
                    "schedule_interval_ms INTEGER NOT NULL DEFAULT 0")
            if "trigger_entities_json" not in columns:
                self._conn.execute(
                    "ALTER TABLE rules ADD COLUMN "
                    "trigger_entities_json TEXT NOT NULL DEFAULT '[]'")
            if "trigger_relations_json" not in columns:
                self._conn.execute(
                    "ALTER TABLE rules ADD COLUMN "
                    "trigger_relations_json TEXT NOT NULL DEFAULT '[]'")
            self._conn.commit()

    def close(self):
        with self._lock:
            self._conn.close()

    # ── 规则 ──────────────────────────────────────────────

    def insert_rule(self, rule: dict) -> str:
        """rule: RuleConfig 字段的 dict（trigger_attributes/actions 为 list）。"""
        rule_id = rule.get("rule_id") or new_rule_id()
        ts = now_ms()
        with self._lock:
            self._conn.execute(
                """INSERT INTO rules
                   (rule_id, project_id, graph_id, ontology_version_id, name,
                    description, sparql_text, device_var, mode,
                    data_missing_policy, min_interval_ms, enabled,
                    schedule_interval_ms,
                    trigger_entities_json, trigger_relations_json,
                    trigger_attributes_json, actions_json,
                    created_at_ms, updated_at_ms)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    rule_id,
                    rule["project_id"],
                    rule["graph_id"],
                    rule.get("ontology_version_id") or "",
                    rule["name"],
                    rule.get("description") or "",
                    rule["sparql_text"],
                    rule.get("device_var") or "",
                    rule.get("mode", "BOTH"),
                    rule.get("data_missing_policy", "MISS"),
                    int(rule.get("min_interval_ms") or 0),
                    1 if rule.get("enabled", True) else 0,
                    int(rule.get("schedule_interval_ms") or 0),
                    json.dumps(rule.get("trigger_entities") or [], ensure_ascii=False),
                    json.dumps(rule.get("trigger_relations") or [], ensure_ascii=False),
                    json.dumps(rule.get("trigger_attributes") or [], ensure_ascii=False),
                    json.dumps(rule.get("actions") or [], ensure_ascii=False),
                    ts,
                    ts,
                ),
            )
            self._conn.commit()
        return rule_id

    def update_rule(self, rule_id: str, rule: dict) -> bool:
        ts = now_ms()
        with self._lock:
            cur = self._conn.execute(
                """UPDATE rules SET
                     project_id=?, graph_id=?, ontology_version_id=?, name=?,
                     description=?, sparql_text=?, device_var=?, mode=?,
                     data_missing_policy=?, min_interval_ms=?, enabled=?,
                     schedule_interval_ms=?,
                     trigger_entities_json=?, trigger_relations_json=?,
                     trigger_attributes_json=?, actions_json=?, updated_at_ms=?
                   WHERE rule_id=?""",
                (
                    rule["project_id"],
                    rule["graph_id"],
                    rule.get("ontology_version_id") or "",
                    rule["name"],
                    rule.get("description") or "",
                    rule["sparql_text"],
                    rule.get("device_var") or "",
                    rule.get("mode", "BOTH"),
                    rule.get("data_missing_policy", "MISS"),
                    int(rule.get("min_interval_ms") or 0),
                    1 if rule.get("enabled", True) else 0,
                    int(rule.get("schedule_interval_ms") or 0),
                    json.dumps(rule.get("trigger_entities") or [], ensure_ascii=False),
                    json.dumps(rule.get("trigger_relations") or [], ensure_ascii=False),
                    json.dumps(rule.get("trigger_attributes") or [], ensure_ascii=False),
                    json.dumps(rule.get("actions") or [], ensure_ascii=False),
                    ts,
                    rule_id,
                ),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def delete_rule(self, rule_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM rules WHERE rule_id=?", (rule_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def get_rule(self, rule_id: str):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM rules WHERE rule_id=?", (rule_id,)
            ).fetchone()
        return self._row_to_rule(row) if row else None

    def list_rules(self, project_id=None, graph_id=None, enabled=None, keyword=None):
        clauses, params = [], []
        if project_id:
            clauses.append("project_id=?")
            params.append(project_id)
        if graph_id:
            clauses.append("graph_id=?")
            params.append(graph_id)
        if enabled is not None:
            clauses.append("enabled=?")
            params.append(1 if enabled else 0)
        if keyword:
            clauses.append("(name LIKE ? OR description LIKE ?)")
            params.extend([f"%{keyword}%", f"%{keyword}%"])
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM rules{where} ORDER BY updated_at_ms DESC", params
            ).fetchall()
        return [self._row_to_rule(r) for r in rows]

    def all_rules(self):
        return self.list_rules()

    @staticmethod
    def _row_to_rule(row):
        return {
            "rule_id": row["rule_id"],
            "project_id": row["project_id"],
            "graph_id": row["graph_id"],
            "ontology_version_id": row["ontology_version_id"] or "",
            "name": row["name"],
            "description": row["description"] or "",
            "sparql_text": row["sparql_text"],
            "device_var": row["device_var"] or "",
            "mode": row["mode"],
            "data_missing_policy": row["data_missing_policy"],
            "min_interval_ms": row["min_interval_ms"],
            "enabled": bool(row["enabled"]),
            "schedule_interval_ms": row["schedule_interval_ms"],
            "trigger_entities": json.loads(row["trigger_entities_json"]),
            "trigger_relations": json.loads(row["trigger_relations_json"]),
            "trigger_attributes": json.loads(row["trigger_attributes_json"]),
            "actions": json.loads(row["actions_json"]),
            "created_at_ms": row["created_at_ms"],
            "updated_at_ms": row["updated_at_ms"],
        }

    # ── 检查记录 ────────────────────────────────────────────

    def save_check(self, check: dict) -> str:
        check_id = check.get("check_id") or new_check_id()
        with self._lock:
            self._conn.execute(
                """INSERT INTO checks
                   (check_id, rule_id, project_id, graph_id, invoked_at_ms,
                    trigger_json, status, device_iri, entity_name,
                    select_rows_json, action_receipts_json, message)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    check_id,
                    check["rule_id"],
                    check.get("project_id") or "",
                    check.get("graph_id") or "",
                    int(check.get("invoked_at_ms") or now_ms()),
                    json.dumps(check.get("trigger") or {}, ensure_ascii=False),
                    check["status"],
                    check.get("device_iri") or "",
                    check.get("entity_name") or "",
                    json.dumps(check.get("select_rows") or [], ensure_ascii=False),
                    json.dumps(check.get("action_receipts") or [], ensure_ascii=False),
                    check.get("message") or "",
                ),
            )
            self._conn.commit()
        return check_id

    def get_check(self, check_id: str):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM checks WHERE check_id=?", (check_id,)
            ).fetchone()
        return self._row_to_check(row) if row else None

    def query_checks(self, rule_id=None, project_id=None, status=None, limit=50, since_ms=None):
        clauses, params = [], []
        if rule_id:
            clauses.append("rule_id=?")
            params.append(rule_id)
        if project_id:
            clauses.append("project_id=?")
            params.append(project_id)
        if status:
            clauses.append("status=?")
            params.append(status)
        if since_ms:
            clauses.append("invoked_at_ms>=?")
            params.append(int(since_ms))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        limit = max(1, min(int(limit or 50), 1000))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM checks{where} ORDER BY invoked_at_ms DESC LIMIT ?",
                params + [limit],
            ).fetchall()
        return [self._row_to_check(r) for r in rows]

    @staticmethod
    def _row_to_check(row):
        return {
            "check_id": row["check_id"],
            "rule_id": row["rule_id"],
            "project_id": row["project_id"] or "",
            "graph_id": row["graph_id"] or "",
            "invoked_at_ms": row["invoked_at_ms"],
            "trigger": json.loads(row["trigger_json"]),
            "status": row["status"],
            "device_iri": row["device_iri"] or "",
            "entity_name": row["entity_name"] or "",
            "select_rows": json.loads(row["select_rows_json"]),
            "action_receipts": json.loads(row["action_receipts_json"]),
            "message": row["message"] or "",
        }
