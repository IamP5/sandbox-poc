#!/usr/bin/env bash
# Brings the whole PoC up on kind. Idempotent: re-run after any code change to rebuild and roll.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=agent-sandbox
STATE=.local
OPENSANDBOX_TAG=release-1.1.1
mkdir -p "$STATE"
# Pools, pool NetworkPolicies, broker reach and proxy ports are rendered from aidlc.contracts.EGRESS.
uv run python -m aidlc.egress_render --check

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
for name in superuser api reconciler keda attach broker git-push; do
  [[ -f $STATE/$name.pw ]] || openssl rand -hex 16 | tr -d "\n" > "$STATE/$name.pw"
done
[[ -f $STATE/opensandbox-api-key ]] || openssl rand -hex 24 | tr -d "\n" > "$STATE/opensandbox-api-key"
[[ -f $STATE/demo-token ]] || printf "demo-%s" "$(openssl rand -hex 8)" > "$STATE/demo-token"
demo_sha=$(tr -d '\n' < "$STATE/demo-token" | shasum -a 256 | cut -d' ' -f1)
# credential-broker: the KEK that wraps every seat's data key, and TLS from a CA only this cluster trusts.
[[ -f $STATE/broker-kek.bin ]] || openssl rand 32 > "$STATE/broker-kek.bin"
if [[ ! -f $STATE/broker-tls.pem ]]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 825 -subj "/CN=aidlc kind broker CA" 2>/dev/null \
    -keyout "$STATE/broker-ca-key.pem" -out "$STATE/broker-ca.pem" -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" -addext "subjectKeyIdentifier=hash"
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=credential-broker.aidlc-system" 2>/dev/null \
    -keyout "$STATE/broker-tls-key.pem" -out "$STATE/broker-tls.csr"
  san=DNS:credential-broker.aidlc-system,DNS:credential-broker.aidlc-system.svc,DNS:credential-broker.aidlc-system.svc.cluster.local,DNS:localhost,IP:127.0.0.1
  printf '%s\n' "basicConstraints=critical,CA:FALSE" "keyUsage=critical,digitalSignature,keyEncipherment" \
    "extendedKeyUsage=serverAuth" "subjectKeyIdentifier=hash" "authorityKeyIdentifier=keyid,issuer" \
    "subjectAltName=$san" > "$STATE/broker-tls.ext"
  openssl x509 -req -in "$STATE/broker-tls.csr" -CA "$STATE/broker-ca.pem" -CAkey "$STATE/broker-ca-key.pem" \
    -CAcreateserial -days 825 -extfile "$STATE/broker-tls.ext" -out "$STATE/broker-tls.pem" 2>/dev/null
fi

apply_secret() { kubectl -n "$1" create secret generic "${@:2}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; }
# The chart owns its namespace, but the server needs the key Secret before it starts: create the
# namespace with Helm's ownership marks so the release adopts it.
kubectl create namespace opensandbox-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label namespace opensandbox-system app.kubernetes.io/managed-by=Helm --overwrite >/dev/null
kubectl annotate namespace opensandbox-system meta.helm.sh/release-name=opensandbox \
  meta.helm.sh/release-namespace=opensandbox-system --overwrite >/dev/null
apply_secret opensandbox-system opensandbox-api-key --from-file=api-key="$STATE/opensandbox-api-key"
apply_secret aidlc-system opensandbox-api-key --from-file=api-key="$STATE/opensandbox-api-key"
apply_secret aidlc-system grant-signing --from-file=grant-signing.pem="$STATE/grant-signing.pem"
apply_secret aidlc-system grant-verify --from-file=grant-verify.pem="$STATE/grant-verify.pem"
apply_secret aidlc-system git-push --from-file=token="$STATE/git-push.pw"
apply_secret aidlc-system postgres-auth \
  --from-file=superuser="$STATE/superuser.pw" --from-file=api="$STATE/api.pw" \
  --from-file=reconciler="$STATE/reconciler.pw" --from-file=keda="$STATE/keda.pw" --from-file=attach="$STATE/attach.pw" \
  --from-file=broker="$STATE/broker.pw" \
  --from-literal=demo-token-sha256="$demo_sha"
apply_secret aidlc-system broker-kek --from-file=kek="$STATE/broker-kek.bin"
apply_secret aidlc-system broker-tls --from-file=tls.crt="$STATE/broker-tls.pem" \
  --from-file=tls.key="$STATE/broker-tls-key.pem" --from-file=ca.crt="$STATE/broker-ca.pem"
# The runners in broker-reachable pools trust the broker through this CA; it is public, so a ConfigMap.
kubectl -n aidlc-os-sandboxes create configmap broker-ca --from-file=ca.crt="$STATE/broker-ca.pem" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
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

# The ConfigMap must exist before dispatch-api starts; the block below fills it.
kubectl -n aidlc-system create configmap gateway-capabilities --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl apply -f deploy/k8s/ -f deploy/opensandbox/20-pools.yaml -f deploy/opensandbox/30-egress.yaml >/dev/null
# With no provider key at all (this kind PoC), canned answers stand in so the real CLIs run end to end.
# Any key turns this off; the manifests never set it, so a copied deployment never fakes a model.
canned=$([[ -z ${ANTHROPIC_API_KEY:-}${OPENAI_API_KEY:-} ]] && echo true || echo false)
kubectl -n aidlc-system set env deploy/llm-gateway GATEWAY_CANNED_AVAILABLE="$canned" >/dev/null
# What the gateway can serve, for the API's agent gate. Booleans only; the keys stay in provider-keys.
has() { [[ -n $1 || $canned == true ]] && echo true || echo false; }
printf '{"ok": true, "upstreams": {"anthropic_messages": %s, "openai_responses": %s}, "vendor_keys": {"kiro": %s}}' \
  "$(has "${ANTHROPIC_API_KEY:-}")" "$(has "${OPENAI_API_KEY:-}")" "$([[ -n ${KIRO_API_KEY:-} ]] && echo true || echo false)" \
  > "$STATE/gateway-capabilities.json"
kubectl -n aidlc-system create configmap gateway-capabilities --from-file=capabilities.json="$STATE/gateway-capabilities.json" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n aidlc-os-sandboxes delete pool spike spike-gvisor --ignore-not-found >/dev/null

# A pod reads its Secrets only at start, so tie each consumer's pod template to the secret contents.
secrets_hash=$(cat "$STATE"/*.pw "$STATE"/*.pem "$STATE/opensandbox-api-key" "$STATE/broker-kek.bin" | shasum -a 256 | cut -c1-16)
for d in git-server dispatch-api dispatch-reconciler dispatch-attach llm-gateway credential-broker; do
  kubectl -n aidlc-system patch deploy "$d" --type merge >/dev/null \
    -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/secrets-hash\":\"$secrets_hash\"}}}}}"
done
# Postgres keeps its data in an emptyDir and loads the schema at init, so a schema change restarts it.
schema_hash=$(shasum -a 256 db/schema.sql | cut -c1-16)
kubectl -n aidlc-system patch deploy postgres --type merge >/dev/null \
  -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/schema-hash\":\"$schema_hash\"}}}}}"
kubectl -n aidlc-system rollout status deploy/postgres --timeout=180s >/dev/null
# Warm sandboxes keep the image they started with, so a rebuilt agent image changes the pool template;
# OpenSandbox then replaces the idle sandboxes and leaves claimed ones alone.
agent_image=$(docker image inspect aidlc/agent-sandbox:dev -f '{{.Id}}' | cut -c8-23)
for p in $(kubectl -n aidlc-os-sandboxes get pools -o name); do
  kubectl -n aidlc-os-sandboxes patch "$p" --type merge >/dev/null \
    -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"aidlc.io/agent-image\":\"$agent_image\"}}}}}"
done
kubectl -n aidlc-system rollout restart deploy/dispatch-api deploy/dispatch-reconciler deploy/dispatch-attach deploy/egress-proxy \
  deploy/credential-broker >/dev/null
kubectl -n aidlc-system rollout status deploy/git-server deploy/dispatch-api deploy/dispatch-reconciler \
  deploy/dispatch-attach deploy/egress-proxy deploy/credential-broker --timeout=180s >/dev/null
kubectl -n aidlc-os-sandboxes wait pool/aidlc-runner --for=jsonpath='{.status.available}'=2 --timeout=300s >/dev/null
for p in aidlc-runner-stub aidlc-runner-anthropic; do
  kubectl -n aidlc-os-sandboxes wait "pool/$p" --for=jsonpath='{.status.available}'=1 --timeout=300s >/dev/null
done

echo "API:      http://localhost:8080"
echo "Terminal: ws://localhost:8082/v1/terminal"
echo "Token:    $(cat "$STATE/demo-token")  (also in $STATE/demo-token)"
