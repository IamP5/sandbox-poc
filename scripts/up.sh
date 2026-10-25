#!/usr/bin/env bash
# Brings the whole PoC up on kind. Idempotent: re-run after any code change to rebuild and roll.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=agent-sandbox
STATE=.local
mkdir -p "$STATE"

if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --config deploy/kind/cluster.yaml
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

helm repo add kedacore https://kedacore.github.io/charts >/dev/null 2>&1 || true
helm upgrade --install keda kedacore/keda --version 2.21.0 -n keda --create-namespace --wait >/dev/null
helm upgrade --install kueue oci://registry.k8s.io/kueue/charts/kueue --version 0.20.3 \
  -n kueue-system --create-namespace --wait >/dev/null
kubectl get runtimeclass gvisor >/dev/null 2>&1 || ./deploy/kind/install-gvisor.sh

docker build -q -t aidlc/dispatch:dev -f deploy/images/dispatch.Dockerfile . >/dev/null
docker build -q -t aidlc/runner:dev -f deploy/images/runner.Dockerfile . >/dev/null
docker build -q -t aidlc/git-server:dev -f deploy/images/git-server.Dockerfile deploy/images >/dev/null
kind load docker-image --name "$CLUSTER" aidlc/dispatch:dev aidlc/runner:dev aidlc/git-server:dev >/dev/null

kubectl apply -f deploy/k8s/00-namespaces.yaml >/dev/null

# Secrets are generated once and kept in .local/ so re-runs do not rotate them under running pods.
[[ -f $STATE/grant-signing.pem ]] || uv run python -m aidlc.grant "$STATE"
for name in superuser api reconciler keda git-push; do
  [[ -f $STATE/$name.pw ]] || openssl rand -hex 16 | tr -d "\n" > "$STATE/$name.pw"
done
[[ -f $STATE/demo-token ]] || printf "demo-%s" "$(openssl rand -hex 8)" > "$STATE/demo-token"
demo_sha=$(tr -d '\n' < "$STATE/demo-token" | shasum -a 256 | cut -d' ' -f1)

apply_secret() { kubectl -n aidlc-system create secret generic "$@" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; }
apply_secret grant-signing --from-file=grant-signing.pem="$STATE/grant-signing.pem"
apply_secret grant-verify --from-file=grant-verify.pem="$STATE/grant-verify.pem"
apply_secret git-push --from-file=token="$STATE/git-push.pw"
apply_secret postgres-auth \
  --from-file=superuser="$STATE/superuser.pw" --from-file=api="$STATE/api.pw" \
  --from-file=reconciler="$STATE/reconciler.pw" --from-file=keda="$STATE/keda.pw" \
  --from-literal=demo-token-sha256="$demo_sha"
if [[ -n ${ANTHROPIC_API_KEY:-} ]]; then
  apply_secret anthropic --from-literal=api-key="$ANTHROPIC_API_KEY"
fi
kubectl -n aidlc-system create configmap postgres-schema --from-file=schema.sql=db/schema.sql \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl apply -f deploy/k8s/ >/dev/null
# A pod reads its Secrets only at start, so tie each consumer's pod template to the secret contents.
secrets_hash=$(cat "$STATE"/*.pw "$STATE"/*.pem | shasum -a 256 | cut -c1-16)
for d in git-server dispatch-api dispatch-reconciler llm-gateway; do
  kubectl -n aidlc-system patch deploy "$d" --type merge >/dev/null \
    -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/secrets-hash\":\"$secrets_hash\"}}}}}"
done
kubectl -n aidlc-system rollout restart deploy/dispatch-api deploy/dispatch-reconciler >/dev/null
kubectl -n aidlc-system rollout status deploy/postgres --timeout=180s >/dev/null
kubectl -n aidlc-system rollout status deploy/git-server deploy/dispatch-api deploy/dispatch-reconciler --timeout=180s >/dev/null

echo "API:   http://localhost:8080"
echo "Token: $(cat "$STATE/demo-token")  (also in $STATE/demo-token)"
