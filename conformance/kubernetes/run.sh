#!/usr/bin/env bash
# Deploys the kustomize tls overlay on kind and checks that the registry reads
# and reloads its configuration through the Kubernetes API. See README.md.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
cluster=${KIND_CLUSTER:-angos-e2e}
image=${IMAGE:-localhost/angos:e2e}
port=${PORT:-18443}
namespace=angos-e2e
registry=https://127.0.0.1:$port
work=$(mktemp -d)
first='$argon2id$v=19$m=19456,t=2,p=1$Bs4U/aWqF+BnOAafizvT6g$MhvUEYb/kKU+mAni8e3JkhUC0L2jxL/9tBY57GuvVMo'
second='$argon2id$v=19$m=19456,t=2,p=1$+cMiXKVgjTM22i0vklkrpA$OmGlG7H6wljJCkYGoziLhRt+vidDnL8UXoOcy+KjVkY'

k() { kubectl --context "kind-$cluster" --namespace "$namespace" "$@"; }

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# Retries a check until it passes, or fails the run after `timeout` seconds.
eventually() {
  local timeout=$1 what=$2
  shift 2
  local deadline=$((SECONDS + timeout))
  until "$@"; do
    ((SECONDS < deadline)) || fail "$what, within ${timeout}s"
    sleep 2
  done
  echo "ok: $what"
}

on_exit() {
  local status=$?
  [[ -n ${forward:-} ]] && { kill "$forward"; wait "$forward"; } 2>/dev/null || true
  if ((status == 0)); then
    kubectl --context "kind-$cluster" delete namespace "$namespace" --wait=false >/dev/null
  else
    echo "--- pods and events" >&2
    k get pods,events >&2 || true
    echo "--- registry log" >&2
    k logs deploy/angos --tail=60 >&2 || true
    echo "kept namespace $namespace of kind cluster $cluster for inspection" >&2
  fi
  rm -rf "$work"
}
trap on_exit EXIT

# The status of /v2/ for `user:password`: 200 once the identity exists.
status() { curl -sk -o /dev/null -w '%{http_code}' -u "$1" "$registry/v2/"; }
login_is() { [[ $(status "$1") == "$2" ]]; }

subject() { openssl s_client -connect "127.0.0.1:$port" </dev/null 2>/dev/null | openssl x509 -noout -subject; }
serves() { [[ $(subject) == *"$1"* ]]; }

# Whether the registry logged `text` since the last `mark`.
mark() { lines=$(k logs "$pod" | wc -l); }
logged() { k logs "$pod" | tail -n "+$((lines + 1))" | grep -q "$1"; }

answers() { [[ $(curl -sk -o /dev/null -w '%{http_code}' "$registry/healthz") == 200 ]]; }

sha() { openssl dgst -sha256 -r "$1" | cut -d' ' -f1; }

identity() {
  printf '[auth.identity.%s]\nusername = "%s"\npassword = "%s"\n' "$1" "$1" "$first"
}

# Replaces a ConfigMap with one key, read from standard input.
config_map() {
  cat >"$work/$2"
  k create configmap "$1" --from-file="$2=$work/$2" --dry-run=client -o yaml | k apply -f - >/dev/null
}

tls_secret() {
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$1" \
    -keyout "$work/$1.key" -out "$work/$1.crt" 2>/dev/null
  k create secret tls server-tls-certificate --cert="$work/$1.crt" --key="$work/$1.key" \
    --dry-run=client -o yaml | k apply -f - >/dev/null
}

# Uploads a file as a blob of `repository`, in one PUT.
upload() {
  local repository=$1 file=$2 digest=$3 location separator='?'
  location=$(curl -sfk -u admin:second-password -X POST -D - -o /dev/null \
    "$registry/v2/$repository/blobs/uploads/" | tr -d '\r' | awk -F': ' 'tolower($1) == "location" { print $2 }')
  [[ $location == http* ]] || location=$registry$location
  [[ $location == *\?* ]] && separator='&'
  curl -sfk -u admin:second-password -X PUT -H 'Content-Type: application/octet-stream' \
    --data-binary "@$file" -o /dev/null "$location${separator}digest=$digest"
}

echo "=== Deploy the tls overlay to kind cluster $cluster"
kind get clusters | grep -qx "$cluster" || kind create cluster --name "$cluster" --wait 120s
[[ $image == localhost/angos:e2e ]] || docker tag "$image" localhost/angos:e2e
kind load docker-image localhost/angos:e2e --name "$cluster"
kubectl --context "kind-$cluster" delete namespace "$namespace" --ignore-not-found --wait >/dev/null
kubectl --context "kind-$cluster" create namespace "$namespace" --save-config >/dev/null
tls_secret angos-e2e-one
k apply --kustomize "$here" >/dev/null
k wait --for=condition=complete job/create-bucket --timeout=180s >/dev/null
k rollout status deploy/angos --timeout=180s >/dev/null
pod=$(k get pods --selector 'app=angos,!job-name' -o jsonpath='{.items[0].metadata.name}')
restarts=$(k get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}')
k port-forward "pod/$pod" "$port:8000" >"$work/port-forward.log" 2>&1 &
forward=$!
eventually 30 "the registry answers through a port-forward" answers
login_is admin:first-password 200 || fail "admin cannot sign in"
login_is team:first-password 200 || fail "the selector did not find angos-snippet-10"
serves angos-e2e-one || fail "the registry does not serve the angos-e2e-one certificate"

echo "=== Rotate the TLS Secret"
tls_secret angos-e2e-two
eventually 30 "the rotated certificate is served" serves angos-e2e-two

echo "=== Rotate the admin password in the credentials Secret"
k patch secret angos-credentials --type merge \
  --patch "{\"stringData\":{\"admin-password-hash\":\"$second\"}}" >/dev/null
eventually 30 "the new admin password is accepted" login_is admin:second-password 200
login_is admin:first-password 401 || fail "the old admin password is still accepted"

echo "=== Edit a named ConfigMap source"
identity ci | config_map angos-scenario scenario.toml
eventually 30 "an identity added to angos-scenario signs in" login_is ci:first-password 200

echo "=== Add a ConfigMap the selector matches"
identity late | config_map angos-snippet-20 snippet-20.toml
k label configmap angos-snippet-20 angos.dev/e2e=snippet >/dev/null
eventually 30 "an identity in a new labelled ConfigMap signs in" login_is late:first-password 200

echo "=== Reference a Secret the Role does not grant"
mark
{
  identity ci
  printf '[auth.identity.denied]\nusername = "denied"\npassword = { from_secret = "not-granted", key = "hash" }\n'
} | config_map angos-scenario scenario.toml
eventually 30 "the reload fails with a 403 naming the Secret" logged 'secret not-granted: 403 Forbidden'
eventually 30 "the previous configuration is kept" logged 'Keeping the previous configuration'
login_is ci:first-password 200 || fail "the failed reload dropped the previous configuration"
printf '# No identity.\n' | config_map angos-scenario scenario.toml
eventually 30 "the reload recovers once the reference is gone" login_is ci:first-password 401

echo "=== Edit a ConfigMap mounted as a file"
identity mounted | config_map angos-file-config file.toml
# The kubelet refreshes a mounted ConfigMap about once a minute.
eventually 180 "an identity added to the mounted file signs in" login_is mounted:first-password 200

echo "=== Push an image and pull it back"
mkdir "$work/layer"
echo "angos e2e" >"$work/layer/hello.txt"
tar -cf "$work/layer.tar" -C "$work/layer" hello.txt
gzip -nc "$work/layer.tar" >"$work/layer.tar.gz"
printf '{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["sha256:%s"]}}' \
  "$(sha "$work/layer.tar")" >"$work/config.json"
layer=sha256:$(sha "$work/layer.tar.gz")
config=sha256:$(sha "$work/config.json")
upload team/app "$work/layer.tar.gz" "$layer" || fail "the layer upload failed"
upload team/app "$work/config.json" "$config" || fail "the config upload failed"
printf '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"%s","size":%d},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"%s","size":%d}]}' \
  "$config" "$(wc -c <"$work/config.json")" "$layer" "$(wc -c <"$work/layer.tar.gz")" >"$work/manifest.json"
curl -sfk -u admin:second-password -X PUT -H 'Content-Type: application/vnd.oci.image.manifest.v1+json' \
  --data-binary "@$work/manifest.json" -o /dev/null "$registry/v2/team/app/manifests/e2e" \
  || fail "the manifest push failed"
curl -sfk -u admin:second-password -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
  -o "$work/pulled.json" "$registry/v2/team/app/manifests/e2e" || fail "the manifest pull failed"
cmp -s "$work/manifest.json" "$work/pulled.json" || fail "the pulled manifest differs"
curl -sfk -u admin:second-password -o "$work/pulled.tar.gz" "$registry/v2/team/app/blobs/$layer" \
  || fail "the layer pull failed"
[[ sha256:$(sha "$work/pulled.tar.gz") == "$layer" ]] || fail "the pulled layer differs"
echo "ok: the pushed image pulls back"

[[ $(k get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}') == "$restarts" ]] \
  || fail "the registry restarted during the reloads"
echo "ok: every change applied without a restart"

echo "=== Run the scrub CronJob"
k create job scrub-e2e --from=cronjob/angos-scrub >/dev/null
k wait --for=condition=complete job/scrub-e2e --timeout=180s >/dev/null || fail "the scrub job did not complete"
k logs job/scrub-e2e | grep -q 'scrub complete: .* 0 failure(s)' || fail "the scrub job reported failures"
echo "ok: the scrub job reads the configuration through the API and completes"

echo "PASS"
