"""Environnements d'exécution, stockage et `config/tables.yaml`."""

import pytest

from pipeline import jobs
from pipeline.core.config.settings import PROJECT_ROOT
from pipeline.core.config.tables import TABLES, get_table, load_tables
from pipeline.core.context import EXECUTION_CONTEXTS, Context, GithubExecutionContext, LocalExecutionContext
from pipeline.core.landing.files import landing_uri
from pipeline.core.storage import S3, LocalStorage, S3Storage


def test_local_storage_is_the_project_data_folder():
    storage = EXECUTION_CONTEXTS["local"]().get_storage()
    assert isinstance(storage, LocalStorage)
    assert storage.uri("silver/regional_energy") == str(PROJECT_ROOT / "data" / "silver" / "regional_energy")
    assert storage.spark_uri("silver/regional_energy") == storage.uri("silver/regional_energy")
    assert storage.storage_options() is None
    assert landing_uri(storage, "odre/eco2mix_regional") == str(PROJECT_ROOT / "data" / "raw" / "odre" / "eco2mix_regional")


def test_github_storage_is_on_s3_with_s3a_for_spark():
    storage = EXECUTION_CONTEXTS["github"]().get_storage()
    assert isinstance(storage, S3Storage)
    s3 = storage.s3
    assert storage.uri("gold/t") == f"s3://{s3.bucket}/{s3.prefix}/data/gold/t"
    assert storage.spark_uri("gold/t") == f"s3a://{s3.bucket}/{s3.prefix}/data/gold/t"
    assert landing_uri(storage, "odre/eco2mix_regional") == f"s3a://{s3.bucket}/{s3.prefix}/data/raw/odre/eco2mix_regional"


@pytest.mark.parametrize("kind", ["local", "s3"])
def test_storage_files_behave_the_same_on_disk_and_on_s3(kind, tmp_path, fake_s3):
    storage = LocalStorage(tmp_path) if kind == "local" else S3Storage(S3(bucket="lake", region="r"), fake_s3)
    assert storage.read_file("monitoring/runs/2026-12.jsonl") == b""
    assert storage.list_files("raw/source") == []
    storage.write_file("raw/source/b.csv", b"b")
    storage.write_file("raw/source/a.csv", b"a")
    storage.write_file("raw/source_other/c.csv", b"c")
    storage.write_file("raw/source/a.csv", b"a2")
    assert storage.read_file("raw/source/a.csv") == b"a2"
    assert [path for path, _ in storage.list_files("raw/source")] == ["raw/source/a.csv", "raw/source/b.csv"]
    assert all(modified_at.tzinfo is not None for _, modified_at in storage.list_files("raw/source"))
    storage.delete_file("raw/source/a.csv")
    assert [path for path, _ in storage.list_files("raw/source")] == ["raw/source/b.csv"]


def test_github_storage_options_take_keys_from_environment(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    execution = GithubExecutionContext(S3(bucket="lake", region="r", endpoint="https://s3.example.org"))
    options = execution.get_storage().storage_options()
    assert options["AWS_ENDPOINT_URL"] == "https://s3.example.org"
    assert (options["AWS_ACCESS_KEY_ID"], options["AWS_SECRET_ACCESS_KEY"]) == ("id", "secret")


def test_configure_gives_the_steps_their_storage(local_execution):
    ctx = local_execution.configure("pipeline-test")
    assert isinstance(ctx, Context) and ctx.appName == "pipeline-test"
    assert ctx.table_uri("silver.regional_energy") == str(local_execution.data_dir / "silver" / "regional_energy")
    with pytest.raises(KeyError, match="silver.inconnue absente de config/tables.yaml"):
        ctx.table_uri("silver.inconnue")


def test_every_bronze_silver_and_gold_step_has_its_table_in_the_yaml():
    step_tables = {".".join(name.split(".")[1:]) for name in jobs.all_step_names() if ".landing." not in name}
    assert step_tables == set(TABLES)
    assert get_table("gold.regional_energy_daily").path == "gold/regional_energy_daily"
    assert all(table.version >= 1 for table in TABLES.values())
    paths = [table.path for table in TABLES.values()]
    assert len(paths) == len(set(paths))


def test_tables_yaml_rejects_an_unknown_layer_or_field(tmp_path):
    file = tmp_path / "tables.yaml"
    file.write_text("platinum:\n  t:\n    path: platinum/t\n    version: 1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="couche inconnue platinum"):
        load_tables(file)
    file.write_text("gold:\n  t:\n    path: gold/t\n", encoding="utf-8")
    with pytest.raises(ValueError, match="gold.t mal déclarée"):
        load_tables(file)
    file.write_text("gold:\n  t:\n    path: gold/t\n    version: 2\n", encoding="utf-8")
    assert load_tables(file)["gold.t"].version == 2


def test_local_execution_context_takes_another_data_folder(tmp_path):
    assert LocalExecutionContext(tmp_path).get_storage().uri("gold/t") == str(tmp_path / "gold" / "t")
