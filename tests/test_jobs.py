"""Jobs et exécution des étapes, sans Spark ni réseau."""

from datetime import UTC, datetime

import pytest

from pipeline import jobs
from pipeline.core.context import GithubExecutionContext
from pipeline.core.monitoring.runs import load_runs, log_url, save_runs
from pipeline.core.storage import S3, S3Storage
from pipeline.main import parse_args, run

LAYERS = ["landing", "bronze", "silver", "gold"]


def test_step_names_are_unique_and_follow_source_layer_table():
    names = jobs.all_step_names()
    assert len(names) == len(set(names))
    assert "eco2mix.silver.regional_energy" in names
    for name in names:
        source, layer, _table = name.split(".")
        assert source in jobs.JOBS and layer in LAYERS


def test_each_job_runs_its_own_source_in_layer_order():
    for job, steps in jobs.JOBS.items():
        names = [jobs.step_name(step) for step in steps]
        assert {name.split(".")[0] for name in names} == {job}
        layers = [LAYERS.index(name.split(".")[1]) for name in names]
        assert layers == sorted(layers), f"job {job} : couches dans le désordre"


def _fake_job(monkeypatch):
    def landing(ctx):
        return 10

    def bronze(ctx):
        raise ValueError("colonne puissance_mw invalide\nTrace Java…")

    def silver(ctx):
        raise AssertionError("ne doit pas être lancé")

    for step, layer in ((landing, "landing"), (bronze, "bronze"), (silver, "silver")):
        step.__module__ = f"pipeline.sources.fake.{layer}"
        step.__name__ = "table"
    monkeypatch.setitem(jobs.JOBS, "fake", [landing, bronze, silver])


def test_job_stops_after_a_failure_and_skips_the_following_steps(monkeypatch):
    _fake_job(monkeypatch)
    runs = []
    jobs.run_job("fake", ctx=None, execution_id="e1", runs=runs)

    assert [(run.step, run.status) for run in runs] == [
        ("fake.landing.table", "success"),
        ("fake.bronze.table", "failed"),
        ("fake.silver.table", "skipped"),
    ]
    assert runs[0].rows == 10
    assert runs[1].error == "ValueError : colonne puissance_mw invalide"
    assert runs[2].error == "Non lancé : fake.bronze.table en échec"


def test_run_records_every_step_in_the_runs_table(monkeypatch, local_execution):
    _fake_job(monkeypatch)
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_RUN_ID", "42")

    assert run(["fake"], local_execution) is False
    recorded = load_runs(local_execution.get_storage())
    assert {row["step"]: row["status"] for row in recorded} == {
        "fake.landing.table": "success",
        "fake.bronze.table": "failed",
        "fake.silver.table": "skipped",
    }
    assert {row["log_url"] for row in recorded} == {"https://github.com/owner/repo/actions/runs/42"}


def test_runs_accumulate_and_come_back_most_recent_first(local_execution):
    store = local_execution.get_storage()
    first = jobs.StepRun("e1", "j", "j.gold.t", "success", datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 1, tzinfo=UTC), 5)
    second = jobs.StepRun("e2", "j", "j.gold.t", "failed", datetime(2026, 12, 2, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC), error="x")
    now = datetime(2026, 12, 15, tzinfo=UTC)
    assert load_runs(store, now) == []
    save_runs([first], store)
    save_runs([second], store)
    recorded = load_runs(store, now)
    assert [row["execution_id"] for row in recorded] == ["e2", "e1"]
    assert recorded[1]["started_at"] == datetime(2026, 12, 1, tzinfo=UTC) and recorded[1]["rows"] == 5
    assert (local_execution.data_dir / "monitoring" / "runs" / "2026-12.jsonl").is_file()


def test_runs_are_kept_in_one_file_per_month_on_s3_and_old_months_are_not_read(fake_s3):
    store = S3Storage(S3(bucket="lake", region="r"), fake_s3)

    def step_run(execution, day):
        return jobs.StepRun(execution, "j", "j.gold.t", "success", day, day, 5)

    save_runs([step_run("e1", datetime(2026, 8, 30, tzinfo=UTC))], store)
    save_runs([step_run("e2", datetime(2026, 11, 30, 23, 0, tzinfo=UTC))], store)
    save_runs([step_run("e3", datetime(2026, 12, 1, tzinfo=UTC)), step_run("e3", datetime(2026, 12, 1, 0, 1, tzinfo=UTC))], store)
    save_runs([step_run("e4", datetime(2026, 12, 2, tzinfo=UTC))], store)

    assert sorted(key for _, key in fake_s3.objects) == [
        "pipeline/data/monitoring/runs/2026-08.jsonl",
        "pipeline/data/monitoring/runs/2026-11.jsonl",
        "pipeline/data/monitoring/runs/2026-12.jsonl",
    ]
    recorded = load_runs(store, datetime(2026, 12, 15, tzinfo=UTC))
    # Octobre à décembre sont relus : août ne l'est plus.
    assert [row["execution_id"] for row in recorded] == ["e4", "e3", "e3", "e2"]


def test_error_messages_are_redacted():
    message = jobs.summarize(RuntimeError("GET https://api?token=abc123&x=1 : Authorization: Bearer s3cr3t"))
    assert "abc123" not in message and "s3cr3t" not in message
    assert "token=***" in message


def test_steps_finished_before_an_interruption_are_kept(monkeypatch):
    def landing(ctx):
        return 1

    def bronze(ctx):
        raise KeyboardInterrupt

    for step, layer in ((landing, "landing"), (bronze, "bronze")):
        step.__module__ = f"pipeline.sources.fake.{layer}"
        step.__name__ = "table"
    monkeypatch.setitem(jobs.JOBS, "fake", [landing, bronze])
    runs = []
    with pytest.raises(KeyboardInterrupt):
        jobs.run_job("fake", ctx=None, execution_id="e1", runs=runs)
    assert [run.step for run in runs] == ["fake.landing.table"]


def test_log_url_is_absent_outside_ci(monkeypatch):
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    assert log_url() is None


def test_cli_rejects_an_unknown_job():
    assert parse_args(["run"]).jobs == []
    assert parse_args(["run", "eco2mix", "--env", "github"]).env == "github"
    with pytest.raises(SystemExit):
        parse_args(["run", "inconnu"])


def test_only_github_actions_writes_to_s3_unless_forced(monkeypatch, local_execution):
    github = GithubExecutionContext()
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    assert local_execution.may_write(force=False)
    assert not github.may_write(force=False)
    assert github.may_write(force=True)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert github.may_write(force=False)
