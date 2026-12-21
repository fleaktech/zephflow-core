#!/usr/bin/env bash
# Fetch the images used by the first integration tests concurrently. Testcontainers
# will retry a missing image when it starts the corresponding container.
images=(
  localstack/localstack:3.5
  timescale/timescaledb:2.17.2-pg16
  pgsty/minio:RELEASE.2026-08-04T00-00-00Z
  postgres:16-alpine
)
for image in "${images[@]}"; do
  (
    docker image inspect "$image" >/dev/null 2>&1 ||
      docker pull --quiet "$image" ||
      echo "Could not pull $image in advance. Testcontainers will retry." >&2
  ) &
done
wait
