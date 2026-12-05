#!/usr/bin/env bash
# Download the full-scale datasets listed in manifest.toml and check their SHA-256.
# Usage: datasets/fetch.sh [name ...]      (no names: everything except manual entries)
#        LOCK=1 datasets/fetch.sh ...      print digests to commit into manifest.toml
#        RBENCH_DATASET_MIRROR=<base url> datasets/fetch.sh ...
#            fetch <base url>/<name>/<file> first and fall back to the upstream
#            URL; the SHA-256 in manifest.toml is checked either way, so a
#            mirror can only serve the exact bytes the manifest names.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
dest="${RBENCH_DATA:-$here/cache}"
mkdir -p "$dest"

python3 - "$here/manifest.toml" "$dest" "${LOCK:-0}" "$@" <<'PY'
import hashlib, os, subprocess, sys, tomllib, zipfile
manifest, dest, lock, names = sys.argv[1], sys.argv[2], sys.argv[3] == "1", sys.argv[4:]
with open(manifest, "rb") as fh:
    m = tomllib.load(fh)
for name, d in m.items():
    if names and name not in names:
        continue
    if d.get("manual") and not names:
        print(f"skip {name}: manual download, see manifest.toml")
        continue
    url = d["url"]
    files = d.get("files") or [os.path.basename(url)]
    for f in files:
        src = url + f if url.endswith("/") else url
        out = os.path.join(dest, name, f) if url.endswith("/") else os.path.join(dest, os.path.basename(url))
        os.makedirs(os.path.dirname(out), exist_ok=True)
        if not os.path.exists(out):
            mirror = os.environ.get("RBENCH_DATASET_MIRROR", "").rstrip("/")
            sources = ([f"{mirror}/{name}/{os.path.basename(out)}"] if mirror else []) + [src]
            for i, s in enumerate(sources):
                print(f"fetch {s}")
                r = subprocess.run(["curl", "-fsSL", "--retry", "3", *(["--limit-rate", os.environ["RBENCH_CURL_RATE"]] if os.environ.get("RBENCH_CURL_RATE") else []), "-o", out + ".part", s])
                if r.returncode == 0:
                    break
                if i == len(sources) - 1:
                    sys.exit(f"{name}: download failed from {', '.join(sources)}")
            os.replace(out + ".part", out)
        h = hashlib.sha256()
        with open(out, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        digest = h.hexdigest()
        want = d.get("sha256", "")
        if isinstance(want, dict):
            want = want.get(f, "")
        if lock or not want:
            print(f"{name} {f} sha256={digest}")
        elif want != digest:
            sys.exit(f"{name}: sha256 mismatch: {digest} != {want}")
        if out.endswith(".tar.zst"):
            target = os.path.join(dest, name)
            marker = os.path.join(target, ".extracted")
            if not os.path.exists(marker):
                os.makedirs(target, exist_ok=True)
                subprocess.run(["tar", "--zstd", "-xf", out, "-C", target], check=True)
                open(marker, "w").close()
        if out.endswith(".zip"):
            target = os.path.join(dest, name)
            if not os.path.exists(os.path.join(target, "corpus.jsonl")):
                with zipfile.ZipFile(out) as z:
                    z.extractall(dest)
                inner = os.path.join(dest, os.path.basename(out)[:-4])
                if os.path.isdir(inner) and inner != target:
                    os.replace(inner, target)
print("done")
PY
