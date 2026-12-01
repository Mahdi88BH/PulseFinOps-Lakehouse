# Reopen the repo inside the Spark container (same base as Phase 3).
FROM apache/spark:3.5.0

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
         git curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

USER 185
WORKDIR /workspace
