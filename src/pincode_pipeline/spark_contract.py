"""Turn the data contract into Spark column expressions.

Input: a DataFrame with a column `rec` of type map<string,string> (the raw office
record; Spark's JSON reader keeps numbers and booleans as their text).
Output: typed columns named after the contract fields, plus
`errors` and `warnings` (array<string>) naming every rule a row breaks.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .contract import Contract, Field, Rule

_SPARK_TYPES = {"string": "string", "int": "int", "bigint": "bigint", "boolean": "boolean", "date": "date"}


def _clean(f: Field, blank_as_null: bool) -> Column:
    v = F.col("rec").getItem(f.source_key)
    if blank_as_null:
        v = F.when(F.trim(v) == "", F.lit(None)).otherwise(v)
    if f.null_values:
        v = F.when(v.isin(list(f.null_values)), F.lit(None)).otherwise(v)
    return v


def _typed(f: Field, cleaned: Column) -> Column:
    if f.type == "string":
        return cleaned
    if f.type == "date":
        # source dates look like 2014-03-25T00:00:00Z; the date part is what we keep
        date_part = F.substring(cleaned, 1, 10)
        return F.when(date_part.rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"), date_part.try_cast("date"))
    if f.type == "boolean":
        lowered = F.lower(cleaned)
        return F.when(lowered == "true", F.lit(True)).when(lowered == "false", F.lit(False))
    # int / bigint: only plain integers count (no 6.8E5, no "682 553")
    return F.when(cleaned.rlike(r"^-?[0-9]+$"), cleaned.try_cast(_SPARK_TYPES[f.type]))


def _rule_broken(rule: Rule, typed: Column) -> Column:
    """True when the value is present and breaks the rule (NULLs are the nullable check's job)."""
    if rule.check == "range":
        cond = F.lit(False)
        if rule.min is not None:
            cond = cond | (typed < F.lit(rule.min))
        if rule.max is not None:
            cond = cond | (typed > F.lit(rule.max))
    elif rule.check == "regex":
        cond = ~typed.cast("string").rlike(rule.pattern)
    elif rule.check == "allowed":
        cond = ~typed.isin(list(rule.values))
    elif rule.check == "max_length":
        cond = F.length(typed.cast("string")) > F.lit(rule.value)
    else:  # pragma: no cover - parse_contract rejects unknown checks
        raise ValueError(rule.check)
    return typed.isNotNull() & cond


def apply_contract(df: DataFrame, contract: Contract) -> DataFrame:
    cleaned = {f.name: _clean(f, contract.blank_strings_as_null) for f in contract.fields}
    typed = {f.name: _typed(f, cleaned[f.name]) for f in contract.fields}

    errors, warnings = [], []
    for f in contract.fields:
        c, t = cleaned[f.name], typed[f.name]
        if f.type != "string":
            errors.append(F.when(c.isNotNull() & t.isNull(), F.lit(f"{f.name}:type[{f.type}]")))
        if not f.nullable:
            errors.append(F.when(t.isNull(), F.lit(f"{f.name}:required")))
        for rule in f.rules:
            target = errors if rule.severity == "error" else warnings
            target.append(F.when(_rule_broken(rule, t), F.lit(rule.label(f.name))))

    def _collect(parts: list[Column]) -> Column:
        if not parts:
            return F.array().cast("array<string>")
        return F.filter(F.array(*parts), lambda x: x.isNotNull())

    return df.select(
        "*",
        *[typed[f.name].cast(_SPARK_TYPES[f.type]).alias(f.name) for f in contract.fields],
        _collect(errors).alias("errors"),
        _collect(warnings).alias("warnings"),
    )


def unknown_keys(df: DataFrame, contract: Contract) -> Column:
    """Keys in the raw record that the contract does not list."""
    known = F.array(*[F.lit(f.source_key) for f in contract.fields])
    return F.array_except(F.map_keys(F.col("rec")), known)
