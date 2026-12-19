"""Stable dbt entry point for local Python and Airflow's isolated venv."""

import sys

from dbt.cli.main import dbtRunner

if __name__ == "__main__":
    result = dbtRunner().invoke(sys.argv[1:])
    if result.exception:
        print(str(result.exception), file=sys.stderr)
    sys.exit(0 if result.success else 1)
