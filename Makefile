# rbench: reproducible comparison suite. See README.md.
PY ?= .venv/bin/python
RBENCH ?= .venv/bin/rbench
SYSTEM ?=
AREA ?=
REPS ?= 3

.PHONY: setup lock-python image test smoke smoke-% lock datasets datasets-lock embeddings run dev all report verify reproduce list clean

setup:            ## create .venv with every client at the versions in uv.lock (fails if the lock is stale)
	uv sync --frozen --python 3.12 --extra all --extra datasets --extra dev
	# DuckDB, the measured system, in its own environment: the harness's oracle
	# keeps its own duckdb (systems/duckdb/TUNING.md). Pinned with hashes.
	uv venv --python 3.12 .venv-duckdb
	uv pip install --python .venv-duckdb/bin/python --require-hashes -r systems/duckdb/requirements.lock

lock-python:      ## re-resolve uv.lock and the DuckDB worker's requirements.lock (commit both)
	uv lock
	uv pip compile --python-version 3.12 --generate-hashes -q systems/duckdb/requirements.in -o systems/duckdb/requirements.lock

image:            ## build the harness image (Dockerfile: base images by digest, clients from uv.lock)
	docker build -t rbench-harness:$$(git rev-parse --short HEAD) .

test:             ## unit tests: metrics, fusion, oracle, datasets, adapter translation (no Docker); refused while a busy flag exists
	$(PY) -m rbench.harness.hostguard
	$(PY) -m pytest -q

smoke:            ## every system, tiny data, outcome checks only (needs Docker)
	$(RBENCH) smoke --prune-images

smoke-%:          ## one system, e.g. make smoke-qdrant
	$(RBENCH) smoke $*

lock:             ## pull images and record their digests in systems/*/digests.lock
	$(RBENCH) lock

datasets:         ## download full-scale datasets and check SHA-256 (datasets/manifest.toml)
	datasets/fetch.sh

embeddings:       ## embed BEIR corpora with the pinned model for the hybrid area (datasets/embed.py)
	$(PY) datasets/embed.py

datasets-lock:    ## print dataset digests to commit into manifest.toml
	LOCK=1 datasets/fetch.sh

run:              ## make run SYSTEM=qdrant AREA=vector  (full scale, dedicated host only)
	$(RBENCH) run $(SYSTEM) $(if $(AREA),--area $(AREA)) --scale full --reps $(REPS) --i-know

dev:              ## every system at dev scale: real data cut to fit a 32 GB workstation (never published)
	for s in $$($(RBENCH) list | awk '{print $$1}'); do $(RBENCH) run $$s --scale dev --reps $(REPS) --out results/$$(date -u +%Y-%m-%d)-$$(hostname)-dev || true; done

all:              ## every system, every area, full scale (dedicated host only)
	for s in $$($(RBENCH) list | awk '{print $$1}'); do $(RBENCH) run $$s --scale full --reps $(REPS) --i-know --out results/$$(date -u +%Y-%m-%d)-$$(hostname)-full || true; done

report:           ## rewrite summary.json and write report.html for a results directory: make report DIR=results/...
	$(RBENCH) report $(DIR) --html

verify:           ## make verify DIR=results/...: recompute summary.json, check every pin and digest; no Docker
	$(RBENCH) verify $(DIR)

reproduce:        ## make reproduce SYSTEM=qdrant AREA=vector [PROFILE=profiles/workstation-12g.env]: one system and area, 3 reps, at a published run's profile
	@test -n "$(SYSTEM)" && test -n "$(AREA)" || { echo "usage: make reproduce SYSTEM=<name> AREA=<area> [PROFILE=...]"; exit 2; }
	set -a; . $(or $(PROFILE),profiles/workstation-12g.env); set +a; \
	$(RBENCH) run $(SYSTEM) --area $(AREA) --scale $${SCALE:-dev} --reps $(REPS) --out results/reproduce-$$(date -u +%Y-%m-%dT%H%M)-$(SYSTEM)-$(AREA)

list:
	$(RBENCH) list

clean:
	rm -rf results/dev-* results/*-smoke
