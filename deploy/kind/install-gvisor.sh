#!/usr/bin/env bash
# Installs gVisor (runsc) into every kind worker node and registers RuntimeClass "gvisor".
# Idempotent: re-running re-copies binaries and leaves containerd config untouched if already patched.
set -euo pipefail
CLUSTER=${CLUSTER:-agent-sandbox}
VERSION=${GVISOR_VERSION:-latest}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

url=https://storage.googleapis.com/gvisor/releases/release/${VERSION}/aarch64
[[ $(docker version --format '{{.Server.Arch}}') == amd64 ]] && url=${url%aarch64}x86_64
curl -fsSL -o "$WORK/gvisor.tar.bz2" "$url/gvisor.tar.bz2"
curl -fsSL -o "$WORK/gvisor.tar.bz2.sha512" "$url/gvisor.tar.bz2.sha512"
(cd "$WORK" && shasum -a 512 -c gvisor.tar.bz2.sha512)
mkdir "$WORK/x" && tar -xjf "$WORK/gvisor.tar.bz2" -C "$WORK/x"

for node in $(kind get nodes --name "$CLUSTER" | grep -v control-plane); do
  for f in runsc containerd-shim-runsc-v1 gvisor-bin; do docker cp "$WORK/x/$f" "$node:/usr/local/bin/$f"; done
  docker exec "$node" sh -c '
    grep -q "runtimes.runsc\]" /etc/containerd/config.toml || {
      printf "\n[plugins.\"io.containerd.grpc.v1.cri\".containerd.runtimes.runsc]\n  runtime_type = \"io.containerd.runsc.v1\"\n" >> /etc/containerd/config.toml
      systemctl restart containerd
    }'
  echo "$node: $(docker exec "$node" runsc --version | head -1)"
done

kubectl apply -f - <<'YAML'
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata: {name: gvisor}
handler: runsc
scheduling:
  nodeSelector: {sandbox.aidlc.io/pool: agents}
YAML
