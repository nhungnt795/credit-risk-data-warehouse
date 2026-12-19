"""Run cheap static checks without touching real data."""

import ast
from pathlib import Path

import yaml

root = Path(__file__).resolve().parents[1]
for folder in ["src", "tests", "scripts", "airflow/dags"]:
    for path in (root / folder).rglob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
for path in [*(root / "config").glob("*.yml"), *root.glob("compose*.yaml")]:
    yaml.safe_load(path.read_text(encoding="utf-8"))
print("Python AST and YAML syntax: PASS")
