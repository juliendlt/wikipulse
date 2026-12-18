"""US #2 : script `scripts/kafka.sh`, décision d'architecture et CLAUDE.md.

Aucun Kafka réel : le script est lancé avec un `KAFKA_HOME` de faux exécutables qui
journalisent leurs appels et simulent l'état du broker dans un dossier temporaire.
"""

import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "kafka.sh"
DECISION = ROOT / "docs" / "decisions" / "2026-12-18-streaming-kafka.md"

# Chaque faux exécutable écrit « <nom> <arguments> » dans $FAKE_STATE/calls.log.
FAKES = {
    # `format` pose meta.properties dans le dossier `log.dirs` de la configuration reçue.
    "kafka-storage.sh": """
if [[ "$1" == "random-uuid" ]]; then echo "faux-uuid"; exit 0; fi
config=""; while [[ $# -gt 0 ]]; do [[ "$1" == "-c" ]] && config="$2"; shift; done
dir="$(grep '^log.dirs=' "$config" | cut -d= -f2)"
mkdir -p "$dir" && touch "$dir/meta.properties"
""",
    # Le broker « tourne » tant que ce processus vit.
    "kafka-server-start.sh": """
touch "$FAKE_STATE/running"
exec -a kafka-faux-broker sleep 300
""",
    "kafka-topics.sh": """
[[ -f "$FAKE_STATE/running" ]] || exit 1
case " $* " in
  *" --list "*) cat "$FAKE_STATE/topics" 2>/dev/null ;;
  *" --create "*)
    while [[ $# -gt 0 ]]; do [[ "$1" == "--topic" ]] && echo "$2" >> "$FAKE_STATE/topics"; shift; done ;;
esac
exit 0
""",
}


@pytest.fixture
def kafka(tmp_path):
    """Renvoie `run(commande)` et `calls()` ; arrête le faux broker en fin de test."""
    home, state, data = tmp_path / "kafka_home", tmp_path / "state", tmp_path / "data"
    (home / "bin").mkdir(parents=True)
    state.mkdir()
    for name, body in FAKES.items():
        fake = home / "bin" / name
        fake.write_text(f'#!/usr/bin/env bash\necho "{name} $*" >> "$FAKE_STATE/calls.log"\n{body}')
        fake.chmod(0o755)
    env = {**os.environ, "KAFKA_HOME": str(home), "KAFKA_DATA_DIR": str(data), "FAKE_STATE": str(state)}

    def run(command):
        return subprocess.run([str(SCRIPT), command], env=env, capture_output=True, text=True, timeout=60)

    def calls():
        log = state / "calls.log"
        return log.read_text().splitlines() if log.exists() else []

    run.calls = calls
    yield run
    run("stop")


def test_ca1_start_formate_demarre_et_cree_le_topic(kafka):
    result = kafka("start")

    assert result.returncode == 0, result.stderr
    calls = kafka.calls()
    assert sum(c.startswith("kafka-storage.sh format") for c in calls) == 1
    assert sum(c.startswith("kafka-server-start.sh") for c in calls) == 1
    creations = [c.split() for c in calls if "--create" in c]
    assert len(creations) == 1
    args = creations[0]
    assert args[args.index("--bootstrap-server") + 1] == "127.0.0.1:9092"
    assert args[args.index("--topic") + 1] == "wikimedia.recentchange"
    assert args[args.index("--partitions") + 1] == "1"
    assert args[args.index("--config") + 1] == "retention.ms=86400000"
    status = kafka("status")
    assert status.returncode == 0
    assert "Topic wikimedia.recentchange : présent." in status.stdout


def test_ca1_broker_kraft_un_noeud_en_local(kafka, tmp_path):
    kafka("start")

    config = (tmp_path / "data" / "server.properties").read_text()
    assert "process.roles=broker,controller" in config
    assert "auto.create.topics.enable=false" in config
    assert "listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093" in config
    assert f"log.dirs={tmp_path / 'data'}" in config


def test_ca2_second_start_ne_redemarre_ni_ne_recree(kafka):
    kafka("start")

    result = kafka("start")

    assert result.returncode == 0, result.stderr
    calls = kafka.calls()
    assert sum(c.startswith("kafka-storage.sh format") for c in calls) == 1
    assert sum(c.startswith("kafka-server-start.sh") for c in calls) == 1
    assert sum("--create" in c for c in calls) == 1


def test_ca2_stop_arrete_le_broker_sans_reformater_au_redemarrage(kafka):
    kafka("start")

    stop = kafka("stop")

    assert stop.returncode == 0, stop.stderr
    assert kafka("status").returncode == 1
    assert kafka("start").returncode == 0
    assert sum(c.startswith("kafka-storage.sh format") for c in kafka.calls()) == 1


def test_ca1_kafka_home_absent_message_clair(tmp_path):
    env = {**os.environ, "KAFKA_HOME": str(tmp_path / "absent"), "KAFKA_DATA_DIR": str(tmp_path / "data")}

    result = subprocess.run([str(SCRIPT), "start"], env=env, capture_output=True, text=True, timeout=60)

    assert result.returncode != 0
    assert "reconstruire le devcontainer" in result.stderr


def test_ca3_decision_sections_et_quatre_ecarts():
    text = DECISION.read_text(encoding="utf-8")

    for section in ("Contexte", "Décision", "Alternatives", "Conséquences"):
        assert re.search(rf"^#+ .*{section}", text, re.MULTILINE), f"section absente : {section}"
    lower = text.lower()
    assert "topic kafka" in lower and "landing" in lower  # écart 1 : la landing est un topic Kafka
    assert "_kafka_offset" in text  # écart 2 : bronze identifié par offset
    assert "flux" in lower and "checkpoint" in lower  # écart 3 : étapes en flux
    assert "silver" in lower and "watermark" in lower  # écart 4 : silver avec rejets et dédoublonnage


def test_ca4_claude_md_decrit_la_variante_streaming():
    text = (ROOT / "CLAUDE.md").read_text(encoding="utf-8")
    section = text.split("## Spécificités du projet", 1)[1].split("\n## ", 1)[0]

    assert "wikimedia.recentchange" in section
    assert "_kafka_offset" in section
    assert "flux" in section.lower()
    assert "checkpoint" in section.lower()
    assert "docs/decisions/2026-12-18-streaming-kafka.md" in section
