"""Load and check the YAML data contract (contracts/post_office.yaml).

This module is plain Python so the contract can be checked without Spark;
`spark_contract.py` turns it into Spark expressions.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

TYPES = {"string", "int", "bigint", "boolean", "date"}
CHECKS = {"range", "regex", "allowed", "max_length"}
SEVERITIES = {"error", "warn"}
_NAME_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


class ContractError(ValueError):
    """The contract file itself is malformed."""


@dataclass(frozen=True)
class Rule:
    check: str
    severity: str = "error"
    min: float | None = None
    max: float | None = None
    pattern: str | None = None
    values: tuple | None = None
    value: int | None = None
    description: str | None = None

    def label(self, field_name: str) -> str:
        if self.check == "range":
            return f"{field_name}:range[{self.min},{self.max}]"
        if self.check == "max_length":
            return f"{field_name}:max_length[{self.value}]"
        return f"{field_name}:{self.check}"


@dataclass(frozen=True)
class Field:
    name: str
    type: str
    nullable: bool = True
    source: str | None = None           # key in the raw record; defaults to name
    null_values: tuple[str, ...] = ()
    rules: tuple[Rule, ...] = ()
    description: str | None = None

    @property
    def source_key(self) -> str:
        return self.source or self.name


@dataclass(frozen=True)
class QualityGates:
    min_records: int = 1
    max_rejected_ratio: float = 0.0
    fail_on_unclosed_blocks: bool = False


@dataclass(frozen=True)
class Contract:
    name: str
    version: int
    target_table: str
    fields: tuple[Field, ...]
    gates: QualityGates = field(default_factory=QualityGates)
    blank_strings_as_null: bool = True

    @property
    def field_names(self) -> list[str]:
        return [f.name for f in self.fields]


def _rule(raw: dict, field_name: str) -> Rule:
    check = raw.get("check")
    if check not in CHECKS:
        raise ContractError(f"{field_name}: unknown check {check!r} (expected one of {sorted(CHECKS)})")
    severity = raw.get("severity", "error")
    if severity not in SEVERITIES:
        raise ContractError(f"{field_name}: unknown severity {severity!r}")
    rule = Rule(
        check=check,
        severity=severity,
        min=raw.get("min"),
        max=raw.get("max"),
        pattern=raw.get("pattern"),
        values=tuple(raw["values"]) if "values" in raw else None,
        value=raw.get("value"),
        description=raw.get("description"),
    )
    if check == "range" and rule.min is None and rule.max is None:
        raise ContractError(f"{field_name}: range needs min and/or max")
    if check == "regex":
        if not rule.pattern:
            raise ContractError(f"{field_name}: regex needs a pattern")
        re.compile(rule.pattern)
    if check == "allowed" and not rule.values:
        raise ContractError(f"{field_name}: allowed needs values")
    if check == "max_length" and not isinstance(rule.value, int):
        raise ContractError(f"{field_name}: max_length needs an integer value")
    return rule


def parse_contract(doc: dict) -> Contract:
    fields = []
    seen = set()
    for raw in doc.get("fields") or []:
        name = raw.get("name")
        if not name or not _NAME_RE.match(name):
            raise ContractError(f"bad field name {name!r}")
        if name in seen:
            raise ContractError(f"duplicate field {name}")
        seen.add(name)
        ftype = raw.get("type")
        if ftype not in TYPES:
            raise ContractError(f"{name}: unknown type {ftype!r} (expected one of {sorted(TYPES)})")
        fields.append(Field(
            name=name,
            type=ftype,
            nullable=bool(raw.get("nullable", True)),
            source=raw.get("source"),
            null_values=tuple(raw.get("null_values") or ()),
            rules=tuple(_rule(r, name) for r in raw.get("rules") or ()),
            description=raw.get("description"),
        ))
    if not fields:
        raise ContractError("contract has no fields")
    gates = doc.get("quality_gates") or {}
    return Contract(
        name=doc["contract"],
        version=int(doc.get("version", 1)),
        target_table=doc["target_table"],
        fields=tuple(fields),
        gates=QualityGates(
            min_records=int(gates.get("min_records", 1)),
            max_rejected_ratio=float(gates.get("max_rejected_ratio", 0.0)),
            fail_on_unclosed_blocks=bool(gates.get("fail_on_unclosed_blocks", False)),
        ),
        blank_strings_as_null=bool((doc.get("cleaning") or {}).get("blank_strings_as_null", True)),
    )


def load_contract(path: str | Path) -> Contract:
    with open(path, encoding="utf-8") as fh:
        return parse_contract(yaml.safe_load(fh))
