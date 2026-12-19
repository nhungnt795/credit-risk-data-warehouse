"""Generate local Compose secrets. Never print credentials or replace an existing .env."""

import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECRET_KEYS = {"POSTGRES_PASSWORD", "AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_SECRET_KEY"}


def initialize(root: Path) -> None:
    lines = (root / ".env.example").read_text(encoding="utf-8").splitlines()
    for key in SECRET_KEYS:
        if lines.count(f"{key}=") != 1:
            raise ValueError(f"Expected a single blank {key} in .env.example")
        lines[lines.index(f"{key}=")] = f"{key}={secrets.token_urlsafe(32)}"
    # Compose expands the DB URLs and dbt settings from the generated values.
    fd = os.open(root / ".env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
        stream.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    try:
        initialize(ROOT)
    except FileExistsError:
        print("Existing .env kept unchanged.")
    else:
        print("Created .env. Keep this file private.")
