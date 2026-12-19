"""环境配置加载器，支持 YAML 配置与环境变量覆盖。"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "env.yaml"


def load_config(config_path: Path | None = None) -> Dict[str, Any]:
    """加载环境配置并应用环境变量覆盖。"""
    path = config_path or DEFAULT_CONFIG_PATH
    with path.open("r", encoding="utf-8") as f:
        cfg: Dict[str, Any] = yaml.safe_load(f) or {}

    if os.getenv("HMALL_GATEWAY_URL"):
        cfg.setdefault("gateway", {})["base_url"] = os.environ["HMALL_GATEWAY_URL"].rstrip("/")

    if os.getenv("HMALL_DB_HOST"):
        cfg.setdefault("mysql", {})["host"] = os.environ["HMALL_DB_HOST"]
    if os.getenv("HMALL_DB_PORT"):
        cfg.setdefault("mysql", {})["port"] = int(os.environ["HMALL_DB_PORT"])
    if os.getenv("HMALL_DB_USER"):
        cfg.setdefault("mysql", {})["user"] = os.environ["HMALL_DB_USER"]
    if os.getenv("HMALL_DB_PASSWORD"):
        cfg.setdefault("mysql", {})["password"] = os.environ["HMALL_DB_PASSWORD"]

    if os.getenv("HMALL_MQ_HOST"):
        cfg.setdefault("rabbitmq", {})["host"] = os.environ["HMALL_MQ_HOST"]

    if os.getenv("HMALL_USERNAME"):
        cfg.setdefault("test_account", {})["username"] = os.environ["HMALL_USERNAME"]
    if os.getenv("HMALL_PASSWORD"):
        cfg.setdefault("test_account", {})["password"] = os.environ["HMALL_PASSWORD"]
    if os.getenv("HMALL_PAY_PASSWORD"):
        cfg.setdefault("test_account", {})["pay_password"] = os.environ["HMALL_PAY_PASSWORD"]

    return cfg
