#!/usr/bin/env bash
# Installs prebuilt programs only. No source checkout, SDK, model or GPU dependency.
set -Eeuo pipefail
umask 077
package=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
prefix=/opt/routecache-acceptance
config=/etc/routecache-acceptance
data=/var/lib/routecache-acceptance
service_user=routecache-acceptance
owner=routecache-acceptance-installer-v1
version=0.3.0
mode=offline
upgrade=0
reuse_config=0
while (($#)); do
  case "$1" in
    --mode) [[ $# -ge 2 ]] || exit 2; mode=$2; shift 2;;
    --upgrade) upgrade=1; shift;;
    *) echo 'Usage: sudo ./install.sh [--mode offline|mock|real] [--upgrade]' >&2; exit 2;;
  esac
done
[[ $mode == offline || $mode == mock || $mode == real ]] || { echo 'Invalid installation mode.' >&2; exit 2; }
[[ $EUID == 0 && $(uname -s) == Linux && $(uname -m) == x86_64 ]] || { echo 'Linux x64 root installation required.' >&2; exit 2; }
for path in "$prefix" "$config" "$data"; do [[ ! -L $path ]] || { echo "Installation root symlink refused: $path" >&2; exit 2; }; done
for command in systemctl install sha256sum openssl realpath curl stat getent useradd tar find; do
  command -v "$command" >/dev/null || { echo "Missing OS prerequisite: $command" >&2; exit 2; }
done
[[ -d /run/systemd/system ]] || { echo 'A running systemd host is required.' >&2; exit 2; }
[[ -f $package/SHA256SUMS ]] || { echo 'Missing package checksum inventory.' >&2; exit 2; }
while IFS= read -r line; do
  digest=${line%% *}; file=${line#* }; file=${file# }
  [[ $digest =~ ^[0-9a-f]{64}$ && $file == ./* && $file != *'/../'* && $file != *'/..' && $file != *$'\n'* ]] || { echo 'Unsafe package inventory.' >&2; exit 2; }
  target=$(realpath -e -- "$package/$file")
  [[ $target == "$package/"* && -f $target && ! -L $package/$file ]] || { echo 'Unsafe package file.' >&2; exit 2; }
  [[ $(sha256sum -- "$target" | cut -d ' ' -f 1) == "$digest" ]] || { echo "Checksum mismatch: $file" >&2; exit 2; }
done < "$package/SHA256SUMS"
[[ -z $(find "$package" -type l -print -quit) ]] || { echo 'Package symlinks refused.' >&2; exit 2; }
for binary in gateway loadgen mock-backend acceptance-manager; do
  [[ -x $package/bin/$binary ]] || { echo "Missing prebuilt executable: $binary" >&2; exit 2; }
done
if [[ -e $prefix/.installation-owner ]]; then
  [[ $(cat "$prefix/.installation-owner") == "$owner" && $upgrade == 1 ]] || { echo 'Existing installation; use --upgrade.' >&2; exit 2; }
  "$prefix/current/routecache-ctl" assert-idle
  mode=$(cat "$config/install-mode")
  [[ -f $prefix/installer-owned.txt ]] || { echo 'Ownership inventory missing.' >&2; exit 2; }
  unit_count=0
  while IFS= read -r line; do
    [[ $line == /opt/routecache-acceptance/releases/* ]] && continue
    expected=${line%% *}; path=${line#* }; path=${path# }
    case "$path" in /etc/systemd/system/routecache-acceptance-manager.service|/etc/systemd/system/routecache-acceptance-gateway.service) ;; *) echo 'Invalid installation inventory.' >&2; exit 2;; esac
    [[ -f $path && ! -L $path && $(sha256sum -- "$path" | cut -d ' ' -f 1) == "$expected" ]] || { echo "Modified service file; upgrade refused: $path" >&2; exit 2; }
    unit_count=$((unit_count+1))
  done < "$prefix/installer-owned.txt"
  [[ $unit_count == 2 ]] || { echo 'Incomplete installation inventory.' >&2; exit 2; }
  [[ -L /usr/local/bin/routecache-ctl && $(readlink -- /usr/local/bin/routecache-ctl) == "$prefix/current/routecache-ctl" ]] || { echo 'Modified control entry; upgrade refused.' >&2; exit 2; }
else
  [[ $upgrade == 0 ]] || { echo 'No owned installation to upgrade.' >&2; exit 2; }
  if [[ -f $config/.installation-owner && -f $data/.installation-owner && $(cat "$config/.installation-owner") == "$owner" && $(cat "$data/.installation-owner") == "$owner" ]]; then
    reuse_config=1
    mode=$(cat "$config/install-mode")
    [[ ! -f $data/resource.lock.json ]] || { echo 'Unresolved retained resource lease.' >&2; exit 2; }
  fi
  for path in "$prefix"; do
    [[ ! -e $path ]] || { echo "Refused unowned existing path: $path" >&2; exit 2; }
  done
  if [[ $reuse_config == 0 ]]; then
    for path in "$config" "$data"; do [[ ! -e $path ]] || { echo "Refused unowned existing path: $path" >&2; exit 2; }; done
    getent passwd "$service_user" >/dev/null && { echo 'Refused existing unowned service account.' >&2; exit 2; }
  else
    getent passwd "$service_user" >/dev/null || { echo 'Retained service account is missing; reconcile before reinstalling.' >&2; exit 2; }
  fi
  for unit in routecache-acceptance-manager.service routecache-acceptance-gateway.service; do
    [[ ! -e /etc/systemd/system/$unit ]] || { echo "Refused existing service unit: $unit" >&2; exit 2; }
  done
  [[ ! -e /usr/local/bin/routecache-ctl ]] || { echo 'Refused existing routecache-ctl.' >&2; exit 2; }
fi
release="$prefix/releases/$version"
# Allow an upgrade verification to reuse a version only when its files match exactly.
if [[ -d $release ]]; then
  while IFS= read -r line; do
    digest=${line%% *}; file=${line#* }; file=${file# }
    [[ -f $release/$file && $(sha256sum -- "$release/$file" | cut -d ' ' -f 1) == "$digest" ]] || { echo 'Version exists with different contents; bump product version.' >&2; exit 2; }
  done < "$package/SHA256SUMS"
else
  install -d -m 0755 "$prefix" "$prefix/releases" "$release"
  cp -a -- "$package/." "$release/"
  chown -R root:root -- "$release"
  find "$release" -type d -exec chmod 0755 {} +
  find "$release" -type f -exec chmod go-w {} +
fi
if [[ $upgrade == 0 && $reuse_config == 0 ]]; then
  useradd --system --user-group --home-dir "$data" --shell /usr/sbin/nologin "$service_user"
  install -d -o "$service_user" -g "$service_user" -m 0700 "$config" "$data" "$data/tasks" "$config/secrets"
  printf '%s\n' "$owner" > "$prefix/.installation-owner"
  printf '%s\n' "$owner" > "$data/.installation-owner"
  printf '%s\n' "$owner" > "$config/.installation-owner"
  printf '%s\n' "$mode" > "$config/install-mode"
  for secret in management-token gateway-key gateway-admin-key; do
    openssl rand -hex 32 > "$config/secrets/$secret"
    chown "$service_user:$service_user" "$config/secrets/$secret"
    chmod 0600 "$config/secrets/$secret"
  done
  {
    printf 'ROUTECACHE_ACCEPTANCE_GATEWAY_KEY=%s\n' "$(cat "$config/secrets/gateway-key")"
    printf 'ROUTECACHE_ACCEPTANCE_GATEWAY_ADMIN_KEY=%s\n' "$(cat "$config/secrets/gateway-admin-key")"
  } > "$config/gateway.env"
  gateway_url=http://127.0.0.1:18780
  server_mode=shared
  if [[ $mode == mock ]]; then gateway_url=http://127.0.0.1:18782; fi
  if [[ $mode != offline ]]; then server_mode=dedicated; fi
  cat > "$config/manager.json" <<EOF
{
  "listen": "127.0.0.1:18781",
  "data_dir": "$data",
  "management_token_file": "$config/secrets/management-token",
  "gateway_url": "$gateway_url",
  "gateway_key_file": "$config/secrets/gateway-key",
  "gateway_admin_key_file": "$config/secrets/gateway-admin-key",
  "loadgen_path": "$prefix/current/bin/loadgen",
  "server_mode": "$server_mode",
  "resource_manifest": "$config/resource-manifest.json",
  "max_concurrency": 300,
  "connector_url": "http://127.0.0.1:18781"
}
EOF
  if [[ $mode == offline ]]; then
    # No fabricated owner manifest: shared startup must refuse all real/Mock probes.
    sed -i '/"resource_manifest"/d' "$config/manager.json"
  else
    cat > "$config/resource-manifest.json" <<EOF
{
  "schema": "dedicated-installed-v1",
  "resource_id": "$(openssl rand -hex 16)",
  "gateway_url": "$gateway_url",
  "mode": "$mode",
  "lease_path": "$data/resource.lock",
  "mock_path": "$prefix/current/bin/mock-backend",
  "mock_url": "http://127.0.0.1:18783",
  "mock_model": "routecache-mock"
}
EOF
  fi
  if [[ $mode == mock ]]; then cp -- "$release/config/gateway-mock.yaml" "$config/gateway.yaml";
  else cp -- "$release/config/gateway-real.yaml" "$config/gateway.yaml"; fi
  chown -R "$service_user:$service_user" -- "$config"
  find "$config" -type f -exec chmod 0600 {} +
fi
if [[ $reuse_config == 1 ]]; then printf '%s\n' "$owner" > "$prefix/.installation-owner"; fi
old_release=
if [[ -L $prefix/current ]]; then
  old_release=$(readlink -f -- "$prefix/current")
  [[ $old_release == "$prefix/releases/"* ]] || { echo 'Unowned current target.' >&2; exit 2; }
elif [[ -e $prefix/current ]]; then echo 'Unowned current entry.' >&2; exit 2; fi
if [[ $upgrade == 1 ]]; then systemctl stop routecache-acceptance-manager.service routecache-acceptance-gateway.service; fi
ln -s -- "$release" "$prefix/.current-next"
mv -Tf -- "$prefix/.current-next" "$prefix/current"
cat > /etc/systemd/system/routecache-acceptance-gateway.service <<EOF
[Unit]
Description=RouteCache dedicated acceptance gateway (candidate)
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
User=$service_user
Group=$service_user
EnvironmentFile=$config/gateway.env
ExecStart=$prefix/current/bin/gateway -config $config/gateway.yaml
WorkingDirectory=$data
Restart=no
TimeoutStopSec=120
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
UMask=0077
ReadWritePaths=$data
[Install]
WantedBy=multi-user.target
EOF
cat > /etc/systemd/system/routecache-acceptance-manager.service <<EOF
[Unit]
Description=RouteCache acceptance manager (candidate)
After=network-online.target routecache-acceptance-gateway.service
[Service]
Type=simple
User=$service_user
Group=$service_user
ExecStart=$prefix/current/bin/acceptance-manager -config $config/manager.json
WorkingDirectory=$data
Restart=no
KillMode=mixed
TimeoutStopSec=660
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
UMask=0077
ReadWritePaths=$data
[Install]
WantedBy=multi-user.target
EOF
chmod 0644 /etc/systemd/system/routecache-acceptance-{gateway,manager}.service
ln -sfn -- "$prefix/current/routecache-ctl" /usr/local/bin/routecache-ctl
{
  sha256sum /etc/systemd/system/routecache-acceptance-gateway.service /etc/systemd/system/routecache-acceptance-manager.service
  printf '%s\n' "$release"
} > "$prefix/.installer-owned.pending"
mv -Tf -- "$prefix/.installer-owned.pending" "$prefix/installer-owned.txt"
if ! grep -Fq "  $release/SHA256SUMS" "$prefix/release-inventories.txt" 2>/dev/null; then
  sha256sum "$release/SHA256SUMS" >> "$prefix/release-inventories.txt"
fi
systemctl daemon-reload
systemctl enable routecache-acceptance-manager.service >/dev/null
if [[ $mode != offline ]]; then
  systemctl enable routecache-acceptance-gateway.service >/dev/null
fi
start_services() {
  if [[ $mode != offline ]]; then
    systemctl start routecache-acceptance-gateway.service || return 1
    gateway_port=18780; if [[ $mode == mock ]]; then gateway_port=18782; fi
    gateway_ready=0
    for ((attempt=1;attempt<=30;attempt++)); do
      if systemctl is-active --quiet routecache-acceptance-gateway.service && curl --fail --silent --connect-timeout 1 --max-time 2 "http://127.0.0.1:$gateway_port/healthz" >/dev/null; then gateway_ready=1; break; fi
      sleep 1
    done
    [[ $gateway_ready == 1 ]] || return 1
  fi
  systemctl start routecache-acceptance-manager.service || return 1
  "$prefix/current/routecache-ctl" health --wait >/dev/null || return 1
}
if ! start_services; then
  echo 'Installed files, but service health failed. No model-readiness claim; inspect journalctl.' >&2
  if [[ -n $old_release && $old_release != "$release" ]]; then
    systemctl stop routecache-acceptance-manager.service routecache-acceptance-gateway.service
    ln -s -- "$old_release" "$prefix/.current-rollback"
    mv -Tf -- "$prefix/.current-rollback" "$prefix/current"
    if [[ $mode != offline ]]; then systemctl start routecache-acceptance-gateway.service; fi
    systemctl start routecache-acceptance-manager.service
    echo 'Previous binary release restored; configuration and data preserved.' >&2
  fi
  exit 1
fi
printf '%s\n' "Installed candidate $version ($mode). Services healthy; model connection is a separate check."
printf '%s\n' 'Obtain the management token explicitly with: sudo routecache-ctl token'
