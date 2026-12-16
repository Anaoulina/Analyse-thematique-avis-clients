#!/usr/bin/env bash
set -euo pipefail

# NOTE: Mounting /var/run/docker.sock into the Airflow container gives it host
# Docker control and is acceptable ONLY for a local demonstration environment.
if [ -S /var/run/docker.sock ]; then
    SOCK_GID="$(stat -c '%g' /var/run/docker.sock)"
    if [ "${SOCK_GID}" = "0" ]; then
        chmod 666 /var/run/docker.sock || true
    else
        if ! getent group "${SOCK_GID}" >/dev/null 2>&1; then
            groupadd -g "${SOCK_GID}" docker_host || true
        fi
        usermod -aG "${SOCK_GID}" airflow || true
    fi
fi

mkdir -p /opt/airflow/logs /opt/airflow/dags /opt/airflow/plugins
chown -R airflow:0 /opt/airflow

exec runuser -u airflow -- /entrypoint "$@"
