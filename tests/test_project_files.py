"""Static checks for the Job, Genie and dashboard definitions (no Spark needed)."""
import json
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def test_job_dag_and_notebooks():
    job = json.loads((REPO / "jobs/airwatch_job.json").read_text(encoding="utf-8"))
    tasks = {t["task_key"]: t for t in job["tasks"]}
    for task in tasks.values():
        assert (REPO / task["notebook_task"]["notebook_path"]).is_file()
        for dep in task.get("depends_on", []):
            assert dep["task_key"] in tasks
    # Topological order exists (no cycles) and analysis is the single sink.
    order, pending = [], dict(tasks)
    while pending:
        ready = [k for k, t in pending.items() if all(d["task_key"] in order for d in t.get("depends_on", []))]
        assert ready, "cycle in job DAG"
        order += sorted(ready)
        for k in ready:
            pending.pop(k)
    assert order[0] == "bronze_ingest" and order[-1] == "analysis"
    # Every widget the notebooks read has a job parameter (except silver_path, used for manual sample runs).
    params = {p["name"] for p in job["parameters"]}
    widgets = set()
    for path in (REPO / "notebooks").glob("*.py"):
        widgets |= set(re.findall(r'widgets\.text\("([a-z_]+)"', path.read_text(encoding="utf-8")))
    widgets |= {k for k in re.findall(r'"([a-z_]+)":', (REPO / "notebooks/00_config.py").read_text(encoding="utf-8"))}
    assert widgets - params <= {"silver_path", "metadata_path", "rerun_baseline"}


def test_genie_space_matches_views(tmp_path):
    out = tmp_path / "genie.json"
    subprocess.run([sys.executable, str(REPO / "genie/build_genie_space.py"), "workspace.airwatch", str(out)], check=True)
    space = json.loads(out.read_text(encoding="utf-8"))
    views = set(re.findall(r"VIEW \{db\}\.(bi_\w+)", (REPO / "sql/bi_views.sql").read_text(encoding="utf-8")))
    tables = [t["identifier"].split(".")[-1] for t in space["data_sources"]["tables"]]
    assert set(tables) <= views and tables == sorted(tables)
    for key in ("sample_questions",):
        ids = [x["id"] for x in space["config"][key]]
        assert ids == sorted(ids)
    ids = [x["id"] for x in space["instructions"]["example_question_sqls"]]
    assert ids == sorted(ids) and len(ids) == len(set(ids))
