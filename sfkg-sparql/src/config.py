"""模块配置加载：config.yaml + 环境变量覆盖关键项。"""
import os

import yaml

_DEFAULTS = {
    "server": {"address": "0.0.0.0", "port": 50054},
    "platform": {
        "enabled": False,
        "base_url": "http://127.0.0.1:8004/internal/v1",
        "token_env": "SPARQL_PLATFORM_TOKEN",
        "scene_ids_env": "SPARQL_PLATFORM_SCENE_IDS",
        "timeout_seconds": 5.0,
    },
    "watch": {
        "enabled": False,
        "address": "127.0.0.1:9105",
        "retry_backoff_seconds": [1, 2, 3],
        "reconcile_interval_seconds": 60,
    },
    "executor": {
        "workers": 2,
        "queue_capacity": 256,
        "action_max_attempts": 1,
    },
    "rest": {
        "enabled": True,
        "host": "0.0.0.0",
        "port": 8091,
    },
    "storage": {"db_path": "data/sparql_rules.db"},
}


def _merge(base, override):
    out = dict(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            out[key] = _merge(base[key], value)
        else:
            out[key] = value
    return out


def load_config(path="config.yaml"):
    config = _DEFAULTS
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            config = _merge(_DEFAULTS, yaml.safe_load(f) or {})

    # 环境变量覆盖
    if os.environ.get("SPARQL_RULE_PORT"):
        config["server"]["port"] = int(os.environ["SPARQL_RULE_PORT"])
    if os.environ.get("SPARQL_RULE_ADDRESS"):
        config["server"]["address"] = os.environ["SPARQL_RULE_ADDRESS"]
    if os.environ.get("SPARQL_WATCH_ADDRESS"):
        config["watch"]["address"] = os.environ["SPARQL_WATCH_ADDRESS"]
    if os.environ.get("SPARQL_PLATFORM_ENABLED"):
        config["platform"]["enabled"] = os.environ["SPARQL_PLATFORM_ENABLED"].lower() in ("1", "true", "yes")
    if os.environ.get("SPARQL_PLATFORM_BASE_URL"):
        config["platform"]["base_url"] = os.environ["SPARQL_PLATFORM_BASE_URL"]
    if os.environ.get("SPARQL_DB_PATH"):
        config["storage"]["db_path"] = os.environ["SPARQL_DB_PATH"]
    return config
