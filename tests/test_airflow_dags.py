"""Static DAG integrity checks that do not require importing Airflow locally."""

import ast
from pathlib import Path


def test_all_dag_files_parse_and_define_unique_ids():
    dags = Path(__file__).parents[1] / "airflow" / "dags"
    sources = list(dags.glob("*.py"))
    assert len(sources) >= 5
    identifiers = []
    for path in sources:
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", None) == "DAG"
                and node.args
                and isinstance(node.args[0], ast.Constant)
            ):
                identifiers.append(node.args[0].value)
    assert len(identifiers) == len(set(identifiers))
    assert {"gridstream_daily_incremental", "gridstream_historical_backfill",
            "gridstream_failed_recovery", "gridstream_quality_validation",
            "gridstream_dbt_transform"}.issubset(identifiers)
