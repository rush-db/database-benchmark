# The harness image: the pinned Python and every client at the versions in
# uv.lock. It runs the Docker-free commands (make verify, make test,
# rbench report, scripts/rank-places.py) and the embedded systems. Runs of
# client-server systems drive the host's Docker and run from a checkout
# (README, Quick start). The image keeps .git, so the harness commit it
# records is the one it was built from. Build: make image.
# Base images pinned by digest: python 3.12.15-slim-trixie and uv 0.9.26.
FROM ghcr.io/astral-sh/uv:0.9.26@sha256:9a23023be68b2ed09750ae636228e903a54a05ea56ed03a934d00fe9fbeded4b AS uv
FROM python:3.12.15-slim-trixie@sha256:a0f57064cbdcd6285fa45f51237ab0b35ea8ebaed06a1f5973e89e19dfb86704
COPY --from=uv /uv /uvx /bin/
# git: the harness records its commit and checks the tree (CHARTER §1).
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
ENV UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PYTHON=/usr/local/bin/python3.12
WORKDIR /rbench
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --extra all --extra datasets --extra dev
COPY systems/duckdb/requirements.lock systems/duckdb/requirements.lock
RUN uv venv .venv-duckdb && uv pip install --python .venv-duckdb/bin/python --require-hashes -r systems/duckdb/requirements.lock
COPY . .
RUN uv sync --frozen --extra all --extra datasets --extra dev
ENTRYPOINT ["/rbench/.venv/bin/rbench"]
