"""Checks v1.json and its examples with a JSON Schema validator that burst didn't write.

The Go tests have a small validator of their own. This one makes sure that the schema means the
same to everybody else: pip install -r sdk/python/requirements-dev.txt && python schemas/check.py
"""

import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

HERE = Path(__file__).parent
schema = json.loads((HERE / "v1.json").read_text(encoding="utf-8"))
Draft202012Validator.check_schema(schema)
validator = Draft202012Validator(schema, format_checker=FormatChecker())
lines = (HERE / "v1.examples.ndjson").read_text(encoding="utf-8").splitlines()
for line in lines:
    record = json.loads(line)
    validator.validate(record)
    if validator.is_valid({**record, "unknown": 1}):
        raise SystemExit(f"takes an unknown field: {line}")
print(f"{len(lines)} examples fit {schema['$id']}")
