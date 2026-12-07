import re
from pathlib import Path

import pytest
import yaml

from pincode_pipeline.contract import ContractError, load_contract, parse_contract

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / "contracts" / "post_office.yaml"
SCHEMA = ROOT / "sql" / "001_schema.sql"
SQL_TYPES = {"string": "text", "int": "integer", "bigint": "bigint", "boolean": "boolean", "date": "date"}


def test_contract_loads():
    c = load_contract(CONTRACT)
    names = c.field_names
    assert {"office_id", "office_name", "pincode"} <= set(names)
    required = {f.name for f in c.fields if not f.nullable}
    assert required == {"office_id", "office_name", "pincode"}
    pin = next(f for f in c.fields if f.name == "pincode")
    assert (pin.rules[0].min, pin.rules[0].max) == (100000, 999999)


def test_schema_matches_contract():
    """Every contract field is a column of pincode.post_office with the matching type and nullability."""
    sql = SCHEMA.read_text()
    body = re.search(r"CREATE TABLE IF NOT EXISTS pincode\.post_office \((.*?)\n\);", sql, re.S).group(1)
    block = body.split("-- contract fields")[1].split("-- end of contract fields")[0]
    cols = {}
    for line in block.splitlines():
        m = re.match(r"\s*(\w+)\s+(\w+)(.*)", line)
        if m:
            cols[m.group(1)] = (m.group(2), "NOT NULL" in m.group(3))
    c = load_contract(CONTRACT)
    assert list(cols) == c.field_names, "column order/names differ from the contract"
    for f in c.fields:
        assert cols[f.name] == (SQL_TYPES[f.type], not f.nullable), f.name


@pytest.mark.parametrize("bad, message", [
    ({"fields": [{"name": "a", "type": "float"}]}, "unknown type"),
    ({"fields": [{"name": "a", "type": "int", "rules": [{"check": "between"}]}]}, "unknown check"),
    ({"fields": [{"name": "a", "type": "int", "rules": [{"check": "range"}]}]}, "range needs"),
    ({"fields": [{"name": "a", "type": "int"}, {"name": "a", "type": "int"}]}, "duplicate"),
    ({"fields": [{"name": "A-b", "type": "int"}]}, "bad field name"),
    ({"fields": []}, "no fields"),
])
def test_bad_contracts_are_rejected(bad, message):
    doc = {"contract": "x", "target_table": "t", **bad}
    with pytest.raises(ContractError, match=message):
        parse_contract(doc)


def test_contract_yaml_is_plain_yaml():
    assert yaml.safe_load(CONTRACT.read_text())["contract"] == "post_office"
