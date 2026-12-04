"""Importing the package must not need schemas/ on disk.

The Airflow container mounts src/ but the maintenance job never reads a schema; when
config.py looked the schemas up at import, every nightly maintenance run failed with
FileNotFoundError, Iceberg snapshots were never expired and the object store filled up.
"""

import shutil
import subprocess
import sys
from pathlib import Path

import flight_lakehouse
from flight_lakehouse import config


def test_import_without_schemas_dir(tmp_path: Path) -> None:
    # A copy of the package with no schemas/ beside it, like /opt/airflow/src in Airflow.
    package = Path(flight_lakehouse.__file__).parent
    shutil.copytree(package, tmp_path / "src" / "flight_lakehouse")
    assert not (tmp_path / "schemas").exists()

    code = (
        "import sys; sys.path.insert(0, sys.argv[1]);"
        "import flight_lakehouse.config, flight_lakehouse.streaming.bronze"
    )
    result = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "src")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_latest_schema_is_looked_up_on_use() -> None:
    versions = config.schema_versions()
    assert max(versions) == config.LATEST_SCHEMA_VERSION
    assert versions[max(versions)] == config.POSITIONS_SCHEMA
