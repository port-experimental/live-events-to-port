# syntax=docker/dockerfile:1
# Build stage Python minor version must match the distroless runtime (Debian 12 = 3.11).
FROM python:3.11-slim-bookworm AS build
WORKDIR /src
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --target /install . && mkdir -p /data

FROM gcr.io/distroless/python3-debian12:nonroot
COPY --from=build /install /app
# Checkpoint directory for the poller, writable by the nonroot user (uid 65532).
COPY --from=build --chown=65532:65532 /data /data
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
USER nonroot
ENTRYPOINT ["python3", "-m"]
CMD ["live_events_to_port.sink"]
