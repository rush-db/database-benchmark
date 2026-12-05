"""Load systems/<name>/system.toml and drive each system's Docker Compose stack."""

from __future__ import annotations

import importlib
import json
import os
import socket
import subprocess
import time
import tomllib
import urllib.request
from dataclasses import dataclass, field
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SYSTEMS_DIR = os.path.join(ROOT, "systems")

AREAS = ["vector", "filtering", "text", "hybrid", "schema", "write", "aggregations", "traversals"]
# What a system is, from the vendor's own description (cited in system.toml):
# the HTML report filters and groups by these, never ranks by them.
CATEGORIES = ["graph", "vector", "multimodel", "document", "search", "relational", "key-value", "analytical"]
# Workload, from the same description: oltp when the vendor describes
# operational or transactional serving, olap when it describes analytics,
# htap when it states both; never inferred from the engine's internals.
WORKLOADS = ["oltp", "olap", "htap"]


@dataclass
class System:
    name: str
    title: str
    adapter: str  # "module:Class"
    images: list[str]
    licence: str
    durability: str
    areas: list[str]
    endpoint: dict[str, Any]
    ready: dict[str, Any]
    variant_of: str | None = None
    notes: str = ""
    services: int = 1
    vendor_reviewed: bool = False  # configuration reviewed by the vendor (CHARTER §9)
    # A release candidate built locally and not published, a table:
    # version (the label tables and charts show; never the binary's own
    # report), note, binary_reports (what its binary says it is). Recorded in
    # env.json; `rbench lock` reads its digest without pulling.
    prerelease: dict[str, str] = field(default_factory=dict)
    # The version a published image's binary must report (its image tag): the
    # run reads the running server's report, stops on any other and records it
    # in env.json, so a label and the binary it names never disagree.
    binary_reports: str = ""
    # The pinned release's publication date (YYYY-MM-DD). A run within two
    # weeks of it is recorded as not publishable (METHOD: version selection).
    published: str = ""
    # "server": a Docker Compose stack, reached over the network. "embedded":
    # an in-process library pinned as a Python package (`package`), with no
    # network hop; reported in its own class (CHARTER §2).
    deployment: str = "server"
    package: str = ""
    # A vendor binary run inside a public base image (the vendor publishes no
    # image to a public registry): {url, sha256, path}, path relative to the
    # repository and mounted by compose.yml. Pinned by its SHA-256 (CHARTER §1).
    binary: dict[str, Any] = field(default_factory=dict)
    categories: list[str] = field(default_factory=list)
    # The one category the report groups the system under (one place per
    # system); the first of `categories` unless stated.
    primary_category: str = ""
    workload: list[str] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def embedded(self) -> bool:
        return self.deployment == "embedded"

    @property
    def label(self) -> str:
        """The name tables and charts show: embedded systems say so."""
        if self.prerelease:
            return f"{self.title} {self.prerelease['version']}"
        return f"{self.title} (embedded: no network hop)" if self.embedded else self.title

    def areas_at(self, scale: str) -> list[str]:
        """The areas the system takes part in at a scale: system.toml's
        [out_of_scope] table names areas left out at a scale (for example a
        system whose documented memory sizing cannot hold the full data set),
        with the reason under out_of_scope.reason."""
        out = self.extra.get("out_of_scope", {}).get(scale, [])
        return [a for a in self.areas if a not in out]

    def out_of_scope_reason(self, area: str, scale: str) -> str:
        if area in self.areas and area not in self.areas_at(scale):
            return self.extra["out_of_scope"].get("reason", f"out of scope at {scale} scale") + f" (see systems/{self.name}/TUNING.md)"
        return f"{self.title} does not take part in this area (see systems/{self.name}/TUNING.md)"

    @property
    def dir(self) -> str:
        return os.path.join(SYSTEMS_DIR, self.variant_of or self.name)

    @property
    def compose_file(self) -> str:
        return os.path.join(self.dir, "compose.yml")

    def adapter_class(self):
        mod, cls = self.adapter.split(":")
        return getattr(importlib.import_module(mod), cls)

    def make_adapter(self):
        return self.adapter_class()(dict(self.endpoint))


def load_system(name: str) -> System:
    path = os.path.join(SYSTEMS_DIR, name, "system.toml")
    with open(path, "rb") as fh:
        raw = tomllib.load(fh)
    known = {"name", "title", "adapter", "images", "licence", "durability", "areas", "endpoint", "ready", "variant_of", "notes", "services", "vendor_reviewed", "deployment", "package", "binary", "prerelease", "binary_reports", "published", "categories", "workload", "primary_category"}
    s = System(**{k: v for k, v in raw.items() if k in known}, extra={k: v for k, v in raw.items() if k not in known})
    for key, vocab in (("categories", CATEGORIES), ("workload", WORKLOADS)):
        unknown = [v for v in getattr(s, key) if v not in vocab]
        if unknown:
            raise ValueError(f"{name}: {key} {unknown} not in {vocab}")
    if s.categories and not s.primary_category:
        s.primary_category = s.categories[0]
    if s.primary_category and s.primary_category not in s.categories:
        raise ValueError(f"{name}: primary_category {s.primary_category!r} not in categories {s.categories}")
    if s.binary_reports and not s.prerelease:
        tags = [img.rsplit(":", 1)[-1] for img in s.images]
        if any(t != s.binary_reports for t in tags):
            raise ValueError(f"{name}: binary_reports {s.binary_reports!r} differs from the image tag(s) {tags}")
    return s


def all_systems() -> list[System]:
    out = []
    for name in sorted(os.listdir(SYSTEMS_DIR)):
        if os.path.exists(os.path.join(SYSTEMS_DIR, name, "system.toml")):
            out.append(load_system(name))
    return out


# --- Docker -------------------------------------------------------------------

def compose_files(system: System) -> list[str]:
    """compose.yml is the vendor-tuned configuration. RBENCH_PROFILE=defaults
    adds compose.defaults.yml (shipped defaults, a labelled series, CHARTER §3)."""
    files = ["-f", system.compose_file]
    if os.environ.get("RBENCH_PROFILE") == "defaults":
        override = os.path.join(system.dir, "compose.defaults.yml")
        if os.path.exists(override):
            files += ["-f", override]
    return files


def _compose(system: System, *args: str, check: bool = True, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", f"rbench-{system.name}", *compose_files(system), *args]
    e = {**os.environ, **(env or {})}
    return subprocess.run(cmd, check=check, capture_output=True, text=True, env=e)


def resource_env() -> dict[str, str]:
    """Equal cgroup limits for every database container (CHARTER §2)."""
    return {
        "DB_CPUSET": os.environ.get("DB_CPUSET", "0-7"),
        "DB_CPUS": os.environ.get("DB_CPUS", "8"),
        "DB_MEM": os.environ.get("DB_MEM", "32g"),
    }


def up(system: System, timeout: float | None = None, server_env: dict[str, str] | None = None) -> float:
    """Start the stack and wait until it reports ready, within the settle limit
    (startup is measured: ops startup_s). Returns startup seconds. An embedded
    system has no stack: its adapter opens the database in-process."""
    if system.embedded:
        return 0.0
    from ..adapters.base import settle_s

    timeout = timeout or settle_s()
    if system.binary:
        fetch_binary(system)
    t0 = time.monotonic()
    _compose(system, "up", "-d", "--wait", "--wait-timeout", str(int(timeout)), env={**(server_env or {}), **resource_env()}, check=False)
    wait_ready(system, timeout=max(5.0, timeout - (time.monotonic() - t0)))
    return time.monotonic() - t0


def restack(system: System, server_env: dict[str, str]) -> float:
    """A new, empty stack started with `server_env` (a series' documented
    server settings; {} for the default stack). Returns startup seconds."""
    down(system)
    return up(system, server_env=server_env)


def restart(system: System, timeout: float | None = None) -> float:
    """Restart the stack's containers with their data (volumes kept) and wait
    until it reports ready, within the settle limit. Returns seconds. Used by
    the cold-start series."""
    from ..adapters.base import settle_s

    timeout = timeout or settle_s()
    if system.embedded:
        from ..adapters.base import NotSupported

        raise NotSupported("cold start: an embedded database has no server process to restart")
    t0 = time.monotonic()
    _compose(system, "restart", env=resource_env(), check=True)
    wait_ready(system, timeout=timeout)
    return time.monotonic() - t0


def down(system: System, volumes: bool = True) -> None:
    if system.embedded:
        # Close the in-process database and, like `down -v`, delete its files.
        system.adapter_class().teardown(dict(system.endpoint), remove=volumes)
        return
    args = ["down", "--remove-orphans"] + (["-v"] if volumes else [])
    _compose(system, *args, check=False, env=resource_env())


def logs(system: System, tail: int = 80) -> str:
    if system.embedded:
        return ""
    return _compose(system, "logs", "--tail", str(tail), check=False).stdout


def container_ids(system: System) -> list[str]:
    if system.embedded:
        return []  # no container to sample; the run's scope is the process (cli._embedded_scope)
    out = _compose(system, "ps", "-q", check=False).stdout.split()
    return [c for c in out if c]


def stack_dead(system: System) -> str:
    """Why the stack is not serving: a description of each container that is not
    running (status, exit code, OOM kill), or "" when every container runs.
    Embedded systems have no stack and are never dead."""
    if system.embedded:
        return ""
    ids = _compose(system, "ps", "-a", "-q", check=False).stdout.split()
    if not ids:
        return "no containers"
    out = []
    for c in ids:
        r = subprocess.run(["docker", "inspect", c, "--format", "{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}"], capture_output=True, text=True)
        if r.returncode != 0:
            out.append(f"{c[:12]} gone")
            continue
        name, status, code, oom = r.stdout.split()
        # One-shot services (allow_exited in system.toml: an init that sets up
        # the stack) finish with exit code 0; that is not a dead stack.
        if status == "exited" and code == "0" and oom != "true" and system.extra.get("allow_exited"):
            continue
        if status != "running":
            out.append(f"{name.lstrip('/')} {status}, exit code {code}" + (", OOM-killed" if oom == "true" else ""))
    return "; ".join(out)


def locked_digests(system: System) -> dict[str, str]:
    """image tag -> repo@sha256 from the system's digests.lock."""
    path = os.path.join(system.dir, "digests.lock")
    out: dict[str, str] = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) == 2:
                    out[parts[0]] = parts[1]
    return out


def _pinned_ref(img: str, digest: str) -> str:
    """tag@sha256:... : the tag for people, the digest for Docker."""
    return f"{img}@{digest.split('@', 1)[1]}"


def pin_compose(system: System, locked: dict[str, str]) -> None:
    """Write every locked image into compose.yml as tag@sha256, so a fresh host
    pulls exactly the locked image even when the vendor rebuilds the tag
    (CHARTER §1). Run by `rbench lock`."""
    import re

    with open(system.compose_file, encoding="utf-8") as fh:
        text = fh.read()
    for img, digest in locked.items():
        text = re.sub(rf"(?<![\w./:-]){re.escape(img)}(@sha256:[0-9a-f]{{64}})?(?![\w.:@-])", _pinned_ref(img, digest), text)
    with open(system.compose_file, "w", encoding="utf-8") as fh:
        fh.write(text)


def compose_unpinned(system: System) -> list[str]:
    """Images compose.yml would run by tag alone, or at another digest than
    digests.lock: a run could pull something other than the locked image."""
    if system.embedded or system.prerelease:
        return []
    with open(system.compose_file, encoding="utf-8") as fh:
        text = fh.read()
    locked = locked_digests(system)
    out = []
    for img in system.images:
        if img not in locked or "@sha256:" not in locked[img]:
            out.append(f"{system.name}: {img} has no digest in digests.lock")
        elif _pinned_ref(img, locked[img]) not in text:
            out.append(f"{system.name}: compose.yml does not run {img} at its locked digest {locked[img]}")
    return out


def image_digests(system: System) -> dict[str, str]:
    """Repo digests of the images actually running, recorded in env.json (CHARTER §1).
    compose.yml runs each image by its locked digest, so that is the reference
    looked up; a tag alone is the fallback for an image without a lock."""
    out = {}
    locked = locked_digests(system)
    for img in system.images:
        ref = locked.get(img) if "@sha256:" in locked.get(img, "") else img
        r = subprocess.run(["docker", "image", "inspect", ref, "--format", "{{json .RepoDigests}}"], capture_output=True, text=True)
        if r.returncode == 0:
            digests = json.loads(r.stdout.strip() or "[]")
            out[img] = ref if ref in digests else (digests[0] if digests else "local")
    return out


def on_registry(digest: str) -> bool:
    """Whether ``repo@sha256:...`` resolves on its registry. A RepoDigest alone
    proves nothing: with the containerd image store a local build gets one too,
    so only a registry lookup tells a pullable image from a local one (CHARTER §1)."""
    if "@sha256:" not in digest:
        return False
    try:
        r = subprocess.run(["docker", "buildx", "imagetools", "inspect", "--raw", digest], capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return r.returncode == 0


def package_pin(system: System) -> dict[str, Any]:
    """An embedded system's pinned package, the installed version and whether
    PyPI serves that version (CHARTER §1: the counterpart of a registry digest)."""
    name, _, pinned = system.package.partition("==")
    python = system.extra.get("package_python")  # a system with its own virtual environment (DuckDB)
    try:
        if python:
            r = subprocess.run([os.path.join(ROOT, python), "-I", "-c", f"from importlib import metadata; print(metadata.version({name!r}))"], capture_output=True, text=True)
            installed = r.stdout.strip() if r.returncode == 0 else None
        else:
            from importlib import metadata

            installed = metadata.version(name)
    except Exception:  # noqa: BLE001 - not installed
        installed = None
    try:
        with urllib.request.urlopen(f"https://pypi.org/pypi/{name}/{pinned}/json", timeout=20) as r:
            on_pypi = r.status == 200
    except Exception:  # noqa: BLE001 - unreachable or no such release
        on_pypi = False
    out: dict[str, Any] = {"pinned": system.package, "installed": installed, "on_pypi": on_pypi}
    if python:
        # The harness's own copy of the package (the oracle's duckdb), kept apart
        # from the measured one and recorded next to it.
        try:
            from importlib import metadata

            out["harness_" + name] = metadata.version(name)
        except Exception:  # noqa: BLE001
            out["harness_" + name] = None
        out["environment"] = python
    return out


def _sha256(path: str) -> str | None:
    import hashlib

    try:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for block in iter(lambda: fh.read(1 << 20), b""):
                h.update(block)
        return h.hexdigest()
    except OSError:
        return None


def binary_path(system: System) -> str:
    return os.path.join(ROOT, system.binary["path"])


def fetch_binary(system: System) -> str:
    """Download a pinned vendor binary once and check it against its SHA-256.
    Refuses to return a file that does not match the pin."""
    path = binary_path(system)
    if _sha256(path) != system.binary["sha256"]:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".part"
        urllib.request.urlretrieve(system.binary["url"], tmp)
        got = _sha256(tmp)
        if got != system.binary["sha256"]:
            os.remove(tmp)
            raise RuntimeError(f"{system.name}: {system.binary['url']} has sha256 {got}, pinned {system.binary['sha256']}")
        os.chmod(tmp, 0o755)
        os.replace(tmp, path)
    return path


def binary_pin(system: System) -> dict[str, Any]:
    """The pinned binary, the SHA-256 of the file the container mounts and
    whether they match (recorded in env.json)."""
    got = _sha256(binary_path(system))
    return {"url": system.binary["url"], "pinned": system.binary["sha256"], "sha256": got, "matches": got == system.binary["sha256"]}


def remove_images(system: System) -> None:
    for img in system.images:
        subprocess.run(["docker", "image", "rm", img], capture_output=True, text=True)


def wait_ready(system: System, timeout: float | None = None) -> None:
    from ..adapters.base import settle_s

    deadline = time.monotonic() + (timeout or settle_s())
    last = ""
    while time.monotonic() < deadline:
        exited = _compose(system, "ps", "-a", "--status", "exited", "-q", check=False).stdout.split()
        if exited and not system.extra.get("allow_exited"):
            raise RuntimeError(f"{system.name}: a container exited during startup\n{logs(system)}")
        try:
            if _probe(system.ready):
                return
        except Exception as e:  # noqa: BLE001 - any failure means "not yet"
            last = f"{type(e).__name__}: {e}"
        time.sleep(1.0)
    raise TimeoutError(f"{system.name} not ready after {timeout:.0f}s ({last})\n{logs(system)}")


def _probe(ready: dict[str, Any]) -> bool:
    if "http" in ready:
        req = urllib.request.Request(ready["http"], method=ready.get("method", "GET"))
        for k, v in ready.get("headers", {}).items():
            req.add_header(k, v)
        with urllib.request.urlopen(req, timeout=3) as r:
            body = r.read().decode("utf-8", "replace")
            return r.status < 300 and ready.get("contains", "") in body
    if "tcp" in ready:
        with socket.create_connection(("127.0.0.1", int(ready["tcp"])), timeout=3):
            return True
    raise ValueError(f"unknown readiness probe {ready}")
