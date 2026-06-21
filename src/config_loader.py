"""Load and validate the metadata config that drives the whole pipeline."""
import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class SourceConfig:
    source_name: str
    source_path: str
    format: str
    load_type: str                       # "full" | "incremental"
    merge_keys: list
    options: dict = field(default_factory=dict)
    partition_by: list = field(default_factory=list)
    dq_rules: dict = field(default_factory=dict)


def load_sources(config_path: str) -> list[SourceConfig]:
    raw = json.loads(Path(config_path).read_text())
    sources = [SourceConfig(**s) for s in raw["sources"]]
    _validate(sources)
    return sources


def _validate(sources: list[SourceConfig]) -> None:
    valid_load = {"full", "incremental"}
    for s in sources:
        if s.load_type not in valid_load:
            raise ValueError(f"{s.source_name}: load_type must be one of {valid_load}")
        if not s.merge_keys:
            raise ValueError(f"{s.source_name}: merge_keys is required (used for silver upsert/dedup)")
