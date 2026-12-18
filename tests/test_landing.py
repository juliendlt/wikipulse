"""Landing sur un stockage local ou S3, et extraction des sources, sans réseau."""

import os
from datetime import UTC, datetime, timedelta

from pipeline.core.landing import files as landing
from pipeline.core.storage import S3, LocalStorage, S3Storage
from pipeline.sources.eco2mix import landing as eco2mix_landing

T0 = datetime(2026, 12, 14, 15, 40, 20, tzinfo=UTC)


def test_local_landing_saves_timestamped_file_and_purges_old_ones(tmp_path):
    storage = LocalStorage(tmp_path)
    path = landing.save(storage, "odre/eco2mix_regional", b"a;b\n1;2\n", "csv", T0)
    assert path == str(tmp_path / "raw" / "odre" / "eco2mix_regional" / "20261214T154020Z.csv")
    old = landing.save(storage, "odre/eco2mix_regional", b"a;b\n", "csv", T0 - timedelta(days=5))
    week_ago = (datetime.now(UTC) - timedelta(days=7)).timestamp()
    os.utime(old, (week_ago, week_ago))

    assert landing.purge(storage, "odre/eco2mix_regional", datetime.now(UTC) - timedelta(days=3)) == 1
    assert [file.name for file in (tmp_path / "raw" / "odre" / "eco2mix_regional").iterdir()] == ["20261214T154020Z.csv"]
    assert landing.purge(storage, "absent", datetime.now(UTC)) == 0


def test_s3_landing_saves_under_the_project_prefix_and_purges(fake_s3):
    client = fake_s3
    storage = S3Storage(S3(bucket="lake", region="r"), client)
    path = landing.save(storage, "odre/eco2mix_regional", b"a\n1\n", "csv", T0)

    assert path == "s3://lake/pipeline/data/raw/odre/eco2mix_regional/20261214T154020Z.csv"
    assert landing.landing_uri(storage, "odre/eco2mix_regional") == "s3a://lake/pipeline/data/raw/odre/eco2mix_regional"
    assert landing.purge(storage, "odre/eco2mix_regional", datetime.now(UTC) - timedelta(days=1)) == 0
    assert landing.purge(storage, "odre/eco2mix_regional", datetime.now(UTC) + timedelta(seconds=1)) == 1
    assert client.objects == {}


def test_count_csv_rows_ignores_bom_header_and_blank_lines():
    assert eco2mix_landing.count_csv_rows("\ufeffa;b\n1;2\n\n3;4\n".encode()) == 2
    assert eco2mix_landing.count_csv_rows(b"a;b\n") == 0


def test_eco2mix_landing_saves_the_extraction(monkeypatch, local_execution):
    calls = []
    monkeypatch.setattr(eco2mix_landing, "http_get", lambda url, params, label: calls.append(params) or b"a;b\n1;2\n3;4\n")
    ctx = local_execution.configure()

    assert eco2mix_landing.regional_energy(ctx) == 2
    assert calls[0]["delimiter"] == ";"
    assert len(list((local_execution.data_dir / "raw" / "odre" / "eco2mix_regional").iterdir())) == 1


def test_eco2mix_empty_response_saves_nothing(monkeypatch, local_execution):
    monkeypatch.setattr(eco2mix_landing, "http_get", lambda url, params, label: b"a;b\n")
    assert eco2mix_landing.regional_energy(local_execution.configure()) == 0
    assert not (local_execution.data_dir / "raw" / "odre" / "eco2mix_regional").exists()
