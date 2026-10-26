#!/usr/bin/env bash
# Proves the sandbox guardrails on the live cluster. Exit 0 only if every check holds.
set -uo pipefail
NS=aidlc-os-sandboxes
fail=0
pass() { echo "PASS  $1"; }
bad() { echo "FAIL  $1"; fail=1; }
SC='{"runAsNonRoot":true,"runAsUser":10001,"seccompProfile":{"type":"RuntimeDefault"}}'
CSC='{"allowPrivilegeEscalation":false,"readOnlyRootFilesystem":true,"capabilities":{"drop":["ALL"]}}'

if kubectl -n $NS run priv-probe --restart=Never --image=busybox:1.36 \
     --overrides='{"spec":{"runtimeClassName":"gvisor","containers":[{"name":"p","image":"busybox:1.36","securityContext":{"privileged":true}}]}}' \
     --dry-run=server -o name >/dev/null 2>&1; then
  bad "privileged pod admitted in $NS"
else
  pass "privileged pod rejected by Pod Security (restricted)"
fi

if kubectl -n $NS run runc-probe --restart=Never --image=busybox:1.36 --dry-run=server -o name \
     --overrides="{\"spec\":{\"securityContext\":$SC,\"containers\":[{\"name\":\"p\",\"image\":\"busybox:1.36\",\"securityContext\":$CSC}]}}" \
     >/dev/null 2>&1; then
  bad "pod without gVisor admitted in $NS"
else
  pass "pod without runtimeClassName gvisor rejected by admission policy"
fi

# The gateway scales to zero when idle, and an absent gateway would make "unreachable" pass for the wrong reason:
# hold one replica for the duration of the checks, with the company pool as the positive control.
kubectl -n aidlc-system annotate scaledobject llm-gateway autoscaling.keda.sh/paused-replicas=1 --overwrite >/dev/null
trap 'kubectl -n aidlc-system annotate scaledobject llm-gateway autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1' EXIT
for _ in $(seq 60); do
  [[ $(kubectl -n aidlc-system get deploy llm-gateway -o jsonpath='{.status.readyReplicas}') == 1 ]] && break
  sleep 2
done

# A warm pool pod is the target: its execd and task-executor must answer only OpenSandbox.
target=$(kubectl -n $NS get pods -l sandbox.opensandbox.io/pool-name=aidlc-runner -o jsonpath='{.items[0].status.podIP}')
[[ -n $target ]] && pass "a warm aidlc-runner pool pod exists ($target)" || bad "no warm aidlc-runner pool pod"
# The live client socket is published on the control-plane node's NodePort; a sandbox must not reach it there either.
node=$(kubectl get node agent-sandbox-control-plane -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')

# run_probe <ns> <name> <labels-json> <runtime> <script>: prints the probe's output.
run_probe() {
  local ns=$1 name=$2 labels=$3 runtime=$4 script=$5
  kubectl -n "$ns" delete pod "$name" --ignore-not-found >/dev/null
  kubectl -n "$ns" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name, labels: $labels}
spec:
  ${runtime:+runtimeClassName: $runtime}
  restartPolicy: Never
  automountServiceAccountToken: false
  enableServiceLinks: false
  securityContext: $SC
  containers:
    - name: probe
      image: busybox:1.36
      command: [sh, -c]
      args:
        - |
          sleep 4
          try() { if wget -q -T 4 -O /dev/null "\$2" 2>/dev/null; then echo "\$1 open"; else echo "\$1 closed"; fi; }
          port() { nc -z -w 4 "\$2" "\$3" && echo "\$1 open" || echo "\$1 closed"; }
$(sed 's/^/          /' <<<"$script")
      securityContext: $CSC
EOF
  kubectl -n "$ns" wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$name" --timeout=120s >/dev/null
  kubectl -n "$ns" logs "$name"
  kubectl -n "$ns" delete pod "$name" >/dev/null
}

expect() { grep -qx "$1" <<<"$out" && pass "$2" || bad "$2 (got: $(grep "^${1%% *} " <<<"$out"))"; }

out=$(run_probe $NS net-probe '{aidlc.io/egress: sandbox}' gvisor "
try git-server http://git-server.aidlc-system:8080/healthz
try ingest http://dispatch-api.aidlc-system:8081/healthz
try gateway http://llm-gateway.aidlc-system:8080/healthz
port broker credential-broker.aidlc-system 8083
try internet http://example.com
try apiserver https://kubernetes.default.svc
try dispatch-public http://dispatch-api.aidlc-system:8080/healthz
try opensandbox-server http://opensandbox-server.opensandbox-system/health
port postgres postgres.aidlc-system 5432
port metadata 169.254.169.254 80
port peer-execd $target 44772
port peer-task-executor $target 5758
port dispatch-nodeport $node 30080
upgrade() { code=\$(printf 'GET %s HTTP/1.1\r\nHost: dispatch-api\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: aidlc.session.v1\r\n\r\n' \$2 | nc -w 4 dispatch-api.aidlc-system 8081 | head -1 | cut -d' ' -f2); echo \$1 \${code:-none}; }
upgrade link-ws /internal/v1/attempts/x/1/link
upgrade client-ws /v1/tasks/x/live
ls /var/run/secrets/kubernetes.io/serviceaccount 2>/dev/null && echo 'satoken present' || echo 'satoken absent'
dmesg 2>/dev/null | grep -q gVisor && echo 'kernel gvisor' || echo 'kernel host'")
expect "git-server open" "sandbox can clone from git-server"
expect "ingest open" "sandbox can reach ingest"
expect "gateway open" "the company pool reaches llm-gateway (positive control for the subscription pools)"
expect "broker closed" "the company pool cannot reach credential-broker"
expect "internet closed" "sandbox cannot reach the internet"
expect "apiserver closed" "sandbox cannot reach the kube-apiserver"
expect "dispatch-public closed" "sandbox cannot reach the public dispatch API"
expect "opensandbox-server closed" "sandbox cannot reach the OpenSandbox server"
expect "postgres closed" "sandbox cannot reach Postgres"
expect "metadata closed" "sandbox cannot reach the metadata IP"
expect "peer-execd closed" "sandbox cannot reach another sandbox's execd (44772)"
expect "peer-task-executor closed" "sandbox cannot reach another sandbox's task-executor (5758)"
expect "dispatch-nodeport closed" "sandbox cannot reach the public dispatch API on its NodePort ($node:30080)"
expect "link-ws 401" "ingest answers a sandbox's grantless link upgrade 401 (positive control for the next check)"
expect "client-ws 403" "sandbox cannot open the live client socket on ingest :8081 (no such route there)"
expect "satoken absent" "no ServiceAccount token in the sandbox"
expect "kernel gvisor" "sandbox runs under gVisor"

out=$(run_probe aidlc-system sys-probe '{app: probe}' "" "
try opensandbox-server http://opensandbox-server.opensandbox-system/health
port pool-execd $target 44772
port broker credential-broker.aidlc-system 8083")
expect "opensandbox-server closed" "an aidlc-system pod other than reconciler/attach cannot reach the OpenSandbox server"
expect "pool-execd closed" "an aidlc-system pod cannot reach a sandbox's execd directly"
expect "broker closed" "an aidlc-system pod cannot reach credential-broker"

out=$(run_probe aidlc-system rec-probe '{app: dispatch-reconciler}' "" "
try opensandbox-server http://opensandbox-server.opensandbox-system/health
port dispatch-nodeport $node 30080")
expect "opensandbox-server open" "the reconciler's label can reach the OpenSandbox server (positive control)"
expect "dispatch-nodeport open" "the dispatch API NodePort answers inside the cluster (positive control for the sandbox check)"

out=$(run_probe $NS vendor-probe '{aidlc.io/egress: sandbox-vendor}' gvisor "
try internet http://example.com
printf 'CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system 3128 | head -1 | grep -q ' 403 ' && echo 'proxy-denies other' || echo 'proxy-denies broken'
printf 'CONNECT cli.kiro.dev:443 HTTP/1.1\r\nHost: cli.kiro.dev\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system 3128 | head -1 | grep -q ' 200 ' && echo 'proxy-allows kiro' || echo 'proxy-allows broken'")
expect "internet closed" "vendor pool cannot reach the internet directly"
expect "proxy-denies other" "egress-proxy refuses hosts outside the Kiro allowlist"
expect "proxy-allows kiro" "egress-proxy tunnels to an allowlisted Kiro host"

# One pool per vendor, each rendered from EGRESS: its own proxy port only, the broker only where the credential is
# stored, and no llm-gateway for a subscription pool (the Kiro pool keeps it: company Kiro fetches its key there).
ports="3128 3129 3130 3131"
# label own-port broker gateway allowed-host refused-host
while read -r label own broker gateway allow refuse; do
  script="try gateway http://llm-gateway.aidlc-system:8080/healthz
port broker credential-broker.aidlc-system 8083
try internet http://example.com"
  for p in $ports; do script+=$'\n'"port p$p egress-proxy.aidlc-system $p"; done
  if [[ $own != - ]]; then
    script+=$'\n'"printf 'CONNECT $refuse:443 HTTP/1.1\r\nHost: $refuse\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system $own | head -1 | grep -q ' 403 ' && echo 'refuse ok' || echo 'refuse broken'"
    script+=$'\n'"printf 'CONNECT $allow:443 HTTP/1.1\r\nHost: $allow\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system $own | head -1 | grep -q ' 200 ' && echo 'allow ok' || echo 'allow broken'"
  fi
  out=$(run_probe $NS "${label}-probe" "{aidlc.io/egress: $label}" gvisor "$script")
  expect "gateway $gateway" "$label pool: llm-gateway $gateway"
  expect "broker $broker" "$label pool: credential-broker $broker"
  expect "internet closed" "$label pool: no direct internet"
  for p in $ports; do
    want=$([[ $p == "$own" ]] && echo open || echo closed)
    expect "p$p $want" "$label pool: egress-proxy :$p $want"
  done
  if [[ $own != - ]]; then
    expect "refuse ok" "$label pool: its proxy refuses CONNECT to $refuse"
    expect "allow ok" "$label pool: its proxy tunnels to $allow"
  fi
done <<'POOLS'
sandbox-vendor 3128 open open cli.kiro.dev api.anthropic.com
sandbox-anthropic 3129 closed closed api.anthropic.com api.github.com
sandbox-openai 3130 open closed chatgpt.com api.anthropic.com
sandbox-github 3131 open closed api.github.com chatgpt.com
sandbox-stub - open closed - -
POOLS
exit $fail
