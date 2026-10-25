#!/usr/bin/env bash
# Brings the whole PoC up on kind. Idempotent: re-run after any code change to rebuild and roll.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=agent-sandbox
STATE=.local
OPENSANDBOX_TAG=release-1.1.1
mkdir -p "$STATE"

if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --config deploy/kind/cluster.yaml
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

helm repo add kedacore https://kedacore.github.io/charts >/dev/null 2>&1 || true
helm upgrade --install keda kedacore/keda --version 2.21.0 -n keda --create-namespace --wait >/dev/null
kubectl get runtimeclass gvisor >/dev/null 2>&1 || ./deploy/kind/install-gvisor.sh

# Leftovers of the Job backend: admission is admit() now, and sandboxes live in aidlc-os-sandboxes.
helm uninstall kueue -n kueue-system >/dev/null 2>&1 || true
kubectl delete namespace aidlc-sandboxes kueue-system --ignore-not-found --wait=false >/dev/null

docker build -q -t aidlc/dispatch:dev -f deploy/images/dispatch.Dockerfile . >/dev/null
docker build -q -t aidlc/git-server:dev -f deploy/images/git-server.Dockerfile deploy/images >/dev/null
docker build -q -t aidlc/agent-sandbox:dev -f deploy/images/agent-sandbox.Dockerfile . >/dev/null
kind load docker-image --name "$CLUSTER" aidlc/dispatch:dev aidlc/git-server:dev >/dev/null
# The agent image is large and only sandbox pods use it, so only the workers get it.
kind load docker-image --name "$CLUSTER" --nodes "$CLUSTER-worker,$CLUSTER-worker2" aidlc/agent-sandbox:dev >/dev/null

kubectl apply -f deploy/k8s/00-namespaces.yaml -f deploy/opensandbox/10-sandboxes.yaml >/dev/null

# Secrets are generated once and kept in .local/ so re-runs do not rotate them under running pods.
[[ -f $STATE/grant-signing.pem ]] || uv run python -m aidlc.grant "$STATE"
for name in superuser api reconciler keda attach git-push; do
  [[ -f $STATE/$name.pw ]] || openssl rand -hex 16 | tr -d "\n" > "$STATE/$name.pw"
done
[[ -f $STATE/opensandbox-api-key ]] || openssl rand -hex 24 | tr -d "\n" > "$STATE/opensandbox-api-key"
[[ -f $STATE/demo-token ]] || printf "demo-%s" "$(openssl rand -hex 8)" > "$STATE/demo-token"
demo_sha=$(tr -d '\n' < "$STATE/demo-token" | shasum -a 256 | cut -d' ' -f1)

apply_secret() { kubectl -n "$1" create secret generic "${@:2}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; }
kubectl create namespace opensandbox-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null
apply_secret opensandbox-system opensandbox-api-key --from-file=api-key="$STATE/opensandbox-api-key"
apply_secret aidlc-system opensandbox-api-key --from-file=api-key="$STATE/opensandbox-api-key"
apply_secret aidlc-system grant-signing --from-file=grant-signing.pem="$STATE/grant-signing.pem"
apply_secret aidlc-system grant-verify --from-file=grant-verify.pem="$STATE/grant-verify.pem"
apply_secret aidlc-system git-push --from-file=token="$STATE/git-push.pw"
apply_secret aidlc-system postgres-auth \
  --from-file=superuser="$STATE/superuser.pw" --from-file=api="$STATE/api.pw" \
  --from-file=reconciler="$STATE/reconciler.pw" --from-file=keda="$STATE/keda.pw" --from-file=attach="$STATE/attach.pw" \
  --from-literal=demo-token-sha256="$demo_sha"
provider_args=()
[[ -n ${ANTHROPIC_API_KEY:-} ]] && provider_args+=(--from-literal=anthropic="$ANTHROPIC_API_KEY")
[[ -n ${OPENAI_API_KEY:-} ]] && provider_args+=(--from-literal=openai="$OPENAI_API_KEY")
[[ -n ${KIRO_API_KEY:-} ]] && provider_args+=(--from-literal=kiro="$KIRO_API_KEY")
if ((${#provider_args[@]})); then
  apply_secret aidlc-system provider-keys "${provider_args[@]}"
fi
kubectl -n aidlc-system create configmap postgres-schema --from-file=schema.sql=db/schema.sql \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# OpenSandbox from its own chart at the pinned release.
if [[ ! -d $STATE/opensandbox-src ]]; then
  git clone -q --depth 1 --branch "$OPENSANDBOX_TAG" https://github.com/opensandbox-group/OpenSandbox "$STATE/opensandbox-src"
fi
helm upgrade --install opensandbox "$STATE/opensandbox-src/manifests/charts/opensandbox" --dependency-update \
  -n opensandbox-system -f deploy/opensandbox/values.yaml --wait --timeout 6m >/dev/null

kubectl apply -f deploy/k8s/ -f deploy/opensandbox/20-pools.yaml >/dev/null
kubectl -n aidlc-os-sandboxes delete pool spike spike-gvisor --ignore-not-found >/dev/null

# A pod reads its Secrets only at start, so tie each consumer's pod template to the secret contents.
secrets_hash=$(cat "$STATE"/*.pw "$STATE"/*.pem "$STATE/opensandbox-api-key" | shasum -a 256 | cut -c1-16)
for d in git-server dispatch-api dispatch-reconciler dispatch-attach llm-gateway; do
  kubectl -n aidlc-system patch deploy "$d" --type merge >/dev/null \
    -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/secrets-hash\":\"$secrets_hash\"}}}}}"
done
# Postgres keeps its data in an emptyDir and loads the schema at init, so a schema change restarts it.
schema_hash=$(shasum -a 256 db/schema.sql | cut -c1-16)
kubectl -n aidlc-system patch deploy postgres --type merge >/dev/null \
  -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/schema-hash\":\"$schema_hash\"}}}}}"
kubectl -n aidlc-system rollout status deploy/postgres --timeout=180s >/dev/null
kubectl -n aidlc-system rollout restart deploy/dispatch-api deploy/dispatch-reconciler deploy/dispatch-attach deploy/egress-proxy >/dev/null
kubectl -n aidlc-system rollout status deploy/git-server deploy/dispatch-api deploy/dispatch-reconciler \
  deploy/dispatch-attach deploy/egress-proxy --timeout=180s >/dev/null
kubectl -n aidlc-os-sandboxes wait pool/aidlc-runner --for=jsonpath='{.status.available}'=2 --timeout=300s >/dev/null

echo "API:      http://localhost:8080"
echo "Terminal: ws://localhost:8082/v1/terminal"
echo "Token:    $(cat "$STATE/demo-token")  (also in $STATE/demo-token)"
