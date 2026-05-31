from pathlib import Path
import subprocess
import sys

from dagster import In, Nothing, job, op


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_ROOT / "dbt_pipeline"


@op
def ingest():
    subprocess.run(
        [sys.executable, str(PROJECT_ROOT / "pipeline" / "ingest.py")],
        cwd=PROJECT_ROOT,
        check=True,
    )


@op(ins={"start": In(Nothing)})
def validate():
    subprocess.run(
        [sys.executable, str(PROJECT_ROOT / "pipeline" / "validate.py")],
        cwd=PROJECT_ROOT,
        check=True,
    )


@op(ins={"start": In(Nothing)})
def transform():
    subprocess.run(
        ["dbt", "run", "--profiles-dir", "."],
        cwd=DBT_DIR,
        check=True,
    )


@op(ins={"start": In(Nothing)})
def test_data():
    subprocess.run(
        ["dbt", "test", "--profiles-dir", "."],
        cwd=DBT_DIR,
        check=True,
    )


@job
def ventes_pipeline():
    test_data(transform(validate(ingest())))