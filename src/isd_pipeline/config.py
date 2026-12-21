"""YAML config with dotted overrides (e.g. from the CLI: --set paths.raw=file:///tmp/raw)."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

DEFAULT = Path(os.environ.get("ISD_CONFIG", "config/pipeline.yaml"))


def load(path: str | Path | None = None, overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = yaml.safe_load(Path(path or DEFAULT).read_text())
    for dotted, value in (overrides or {}).items():
        node = cfg
        *parents, leaf = dotted.split(".")
        for k in parents:
            node = node.setdefault(k, {})
        node[leaf] = value
    return cfg


def parse_set(items: list[str]) -> dict[str, Any]:
    out = {}
    for item in items:
        key, _, value = item.partition("=")
        out[key] = yaml.safe_load(value)
    return out
