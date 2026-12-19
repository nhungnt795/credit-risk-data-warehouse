"""Give the shared container group access to generated artifacts, never raw/source files."""

from __future__ import annotations

from credit_warehouse.settings import BRONZE_DIR, OUTPUT_DIR, ROOT, settings


def main():
    config = settings()["io"]
    directories = [BRONZE_DIR, OUTPUT_DIR, ROOT / "dbt/target", ROOT / "dbt/logs"]
    for root in directories:
        root.mkdir(parents=True, exist_ok=True)
        for path in [root, *root.rglob("*")]:
            if path.is_symlink():
                continue
            mode = config["directory_mode"] if path.is_dir() else config["file_mode"]
            path.chmod(int(mode, 8))
    print("Generated artifact directories prepared for the shared container group")


if __name__ == "__main__":
    main()
