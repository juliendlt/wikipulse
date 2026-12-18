FROM mcr.microsoft.com/devcontainers/python:3.12-bookworm

# Java 17 pour Spark, jq pour les scripts
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless jq \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# uv (gestion des dépendances Python)
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

# Dossiers montés en volumes : ils doivent appartenir à l'utilisateur non root
RUN mkdir -p /home/vscode/.claude /home/vscode/.config/gh /home/vscode/.cache/uv \
 && chown -R vscode:vscode /home/vscode/.claude /home/vscode/.config /home/vscode/.cache
