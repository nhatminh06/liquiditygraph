#!/usr/bin/env bash
set -euo pipefail

username=${1:?Usage: ghcr-secret.sh GITHUB_USERNAME NAMESPACE}
namespace=${2:?Usage: ghcr-secret.sh GITHUB_USERNAME NAMESPACE}
[[ "$username" =~ ^[A-Za-z0-9-]+$ ]] || { echo "Invalid username" >&2; exit 2; }
[[ "$namespace" =~ ^[a-z0-9-]+$ ]] || { echo "Invalid namespace" >&2; exit 2; }

read -r -s -p 'GHCR read-only token: ' token
printf '\n' >&2
[[ -n "$token" ]] || { echo "Token is required" >&2; exit 2; }
credential=$(printf '%s:%s' "$username" "$token" | base64 -w0)
unset token
temporary=$(mktemp)
chmod 0600 "$temporary"
trap 'rm -f "$temporary"' EXIT
printf '{"auths":{"ghcr.io":{"auth":"%s"}}}\n' "$credential" > "$temporary"
unset credential
k3s kubectl -n "$namespace" create secret generic ghcr-pull \
  --from-file=.dockerconfigjson="$temporary" \
  --type=kubernetes.io/dockerconfigjson \
  --dry-run=client -o yaml | k3s kubectl apply -f - >/dev/null
echo 'GHCR pull Secret configured.'
