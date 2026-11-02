#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source_root=$(cd -- "$script_dir/../.." && pwd -P)
if [[ ${ROUTECACHE_ISOLATED_BUILD:-} != 1 ]]; then
  echo 'Refused: use a dedicated CI/build host with ROUTECACHE_ISOLATED_BUILD=1.' >&2; exit 2
fi
if [[ $# != 1 || $1 != /* ]]; then echo 'Usage: build-server.sh <absolute-new-output-root>' >&2; exit 2; fi
out=$1
case "$out/" in "$source_root/"*) echo 'Output must be outside source checkout.' >&2; exit 2;; esac
if pgrep -x loadgen >/dev/null || pgrep -f '[l]oadgen-closed-loop' >/dev/null; then
  echo 'Active loadgen on build host; refused.' >&2; exit 2
fi
version=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["product_version"])' "$script_dir/tools.lock.json")
expected_go=go1.27.1
mkdir -p -- "$out"
python3 "$script_dir/verify-source.py" --source "$source_root" --receipt "$out/source-verification.json" --isolated-build-host
revision=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["base_commit"])' "$out/source-verification.json")
export GOTOOLCHAIN=local CGO_ENABLED=0 GOOS=linux GOARCH=amd64
[[ $(go env GOVERSION) == "$expected_go" ]] || { echo "Go $expected_go required" >&2; exit 2; }
stage="$out/routecache-server-$version-linux-x64"
[[ ! -e $stage ]] || { echo 'Output already exists; use a fresh directory.' >&2; exit 2; }
mkdir -p -- "$stage/bin" "$stage/config" "$stage/docs" "$out/cache/go-build" "$out/cache/go-mod"
export GOCACHE="$out/cache/go-build" GOMODCACHE="$out/cache/go-mod"
(
  cd -- "$source_root"
  go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=$version" -o "$stage/bin/gateway" ./cmd/gateway
  go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=$version -X main.sourceRevision=$revision" -o "$stage/bin/loadgen" ./tools/loadgen
  go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=$version" -o "$stage/bin/mock-backend" ./services/mock-backend
)
(
  cd -- "$source_root/services/acceptance-manager"
  go build -trimpath -buildvcs=false -ldflags='-s -w' -o "$stage/bin/acceptance-manager" .
)
install -m 0755 "$script_dir/install.sh" "$stage/install.sh"
install -m 0755 "$script_dir/routectl.sh" "$stage/routecache-ctl"
install -m 0644 "$script_dir/gateway-mock.yaml" "$stage/config/gateway-mock.yaml"
install -m 0644 "$script_dir/gateway-real.yaml" "$stage/config/gateway-real.yaml"
install -m 0644 "$script_dir/tools.lock.json" "$stage/tools.lock.json"
install -m 0644 "$source_root/docs/desktop-acceptance/guides/server-install.md" "$stage/README.md"
install -m 0644 "$source_root/docs/desktop-acceptance/guides/judge-quickstart.md" "$stage/docs/judge-quickstart.md"
install -m 0644 "$source_root/docs/desktop-acceptance/guides/local-models.md" "$stage/local-models.md"
install -m 0644 "$source_root/docs/desktop-acceptance/guides/mock-demo.md" "$stage/docs/mock-demo.md"
install -m 0644 "$source_root/docs/desktop-acceptance/guides/standard-admission.md" "$stage/docs/standard-admission.md"
install -m 0644 "$source_root/docs/desktop-acceptance/metrics.md" "$stage/docs/metrics.md"
install -m 0644 "$source_root/docs/desktop-acceptance/dependencies.md" "$stage/docs/dependencies.md"
install -m 0644 "$source_root/docs/desktop-acceptance/source-provenance.json" "$stage/docs/source-provenance.json"
python3 "$script_dir/collect-go-licenses.py" --source "$source_root" --payload "$stage"
python3 "$script_dir/release_manifest.py" --source "$source_root" --payload "$stage" --platform linux-x64
(cd -- "$stage" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
tar -C "$out" -czf "$out/routecache-server-$version-linux-x64.tar.gz" "$(basename -- "$stage")"
(cd -- "$out" && sha256sum "routecache-server-$version-linux-x64.tar.gz" > server-SHA256SUMS)
python3 - "$out" "$version" <<'PY'
import hashlib, json, pathlib, sys
out, version = pathlib.Path(sys.argv[1]), sys.argv[2]
path = out / f'routecache-server-{version}-linux-x64.tar.gz'
record = {'name':path.name,'version':version,'platform':'linux-x64','bytes':path.stat().st_size,'sha256':hashlib.file_digest(path.open('rb'),'sha256').hexdigest(),'status':'candidate-internal-review'}
(out/'server-packages.json').write_text(json.dumps([record],indent=2)+'\n')
PY
printf '%s\n' "$out/server-packages.json"
