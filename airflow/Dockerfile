FROM docker:29.10.2-cli AS docker-cli

FROM apache/airflow:3.4.1

USER root

# Copy the Docker CLI binary so Airflow tasks can trigger commands in
# reviews-python-app and kafka via the mounted Docker socket (local demo only).
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

COPY entrypoint.sh /usr/local/bin/airflow-docker-entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/airflow-docker-entrypoint.sh \
    && chmod +x /usr/local/bin/airflow-docker-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/airflow-docker-entrypoint.sh"]
CMD ["standalone"]
