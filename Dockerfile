# One image for every pipeline service; each Deployment picks its module with `command`.
FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home app

WORKDIR /app
COPY pyproject.toml ./
COPY busdelay ./busdelay
COPY scripts ./scripts
RUN pip install --no-cache-dir . tzdata

USER 10001
# tini as PID 1 so a SIGKILL sent to the Python process (the chaos test) ends the container
# like a real crash, and SIGTERM from Kubernetes is passed through for a clean shutdown.
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "busdelay.poller"]
