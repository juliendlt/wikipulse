FROM mcr.microsoft.com/devcontainers/python:3.12-bookworm

# Java 17 pour Spark, jq pour les scripts
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless jq \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Kafka (mode KRaft, lancé par scripts/kafka.sh) ; archive vérifiée par sa somme SHA-512 publiée
ARG KAFKA_VERSION=4.4.0
ARG KAFKA_SCALA_VERSION=2.13
RUN set -eu; \
    archive="kafka_${KAFKA_SCALA_VERSION}-${KAFKA_VERSION}.tgz"; \
    # downloads.apache.org ne garde que les versions courantes ; archive.apache.org les garde toutes
    for base in https://downloads.apache.org/kafka https://archive.apache.org/dist/kafka; do \
      curl -fsSL -o "/tmp/$archive" "$base/${KAFKA_VERSION}/$archive" \
      && curl -fsSL -o "/tmp/$archive.sha512" "$base/${KAFKA_VERSION}/$archive.sha512" \
      && break; \
    done; \
    test -s "/tmp/$archive.sha512" || { echo "Téléchargement de $archive impossible" >&2; exit 1; }; \
    # Le fichier .sha512 est au format « nom: HEX HEX … » sur plusieurs lignes
    expected="$(tr -d ' \n' < "/tmp/$archive.sha512" | tr 'A-F' 'a-f' | grep -oE '[0-9a-f]{128}' | head -n 1)"; \
    echo "$expected  /tmp/$archive" | sha512sum -c -; \
    mkdir -p /opt/kafka; \
    tar -xzf "/tmp/$archive" -C /opt/kafka --strip-components=1; \
    rm "/tmp/$archive" "/tmp/$archive.sha512"
ENV KAFKA_HOME=/opt/kafka

# uv (gestion des dépendances Python)
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

# Dossiers montés en volumes : ils doivent appartenir à l'utilisateur non root
RUN mkdir -p /home/vscode/.claude /home/vscode/.config/gh /home/vscode/.cache/uv \
 && chown -R vscode:vscode /home/vscode/.claude /home/vscode/.config /home/vscode/.cache
