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

# A warm pool pod is the target: its execd and task-executor must answer only OpenSandbox.
target=$(kubectl -n $NS get pods -l sandbox.opensandbox.io/pool-name=aidlc-runner -o jsonpath='{.items[0].status.podIP}')
[[ -n $target ]] && pass "a warm aidlc-runner pool pod exists ($target)" || bad "no warm aidlc-runner pool pod"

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
try internet http://example.com
try apiserver https://kubernetes.default.svc
try dispatch-public http://dispatch-api.aidlc-system:8080/healthz
try opensandbox-server http://opensandbox-server.opensandbox-system/health
port postgres postgres.aidlc-system 5432
port metadata 169.254.169.254 80
port peer-execd $target 44772
port peer-task-executor $target 5758
ls /var/run/secrets/kubernetes.io/serviceaccount 2>/dev/null && echo 'satoken present' || echo 'satoken absent'
dmesg 2>/dev/null | grep -q gVisor && echo 'kernel gvisor' || echo 'kernel host'")
expect "git-server open" "sandbox can clone from git-server"
expect "ingest open" "sandbox can reach ingest"
expect "internet closed" "sandbox cannot reach the internet"
expect "apiserver closed" "sandbox cannot reach the kube-apiserver"
expect "dispatch-public closed" "sandbox cannot reach the public dispatch API"
expect "opensandbox-server closed" "sandbox cannot reach the OpenSandbox server"
expect "postgres closed" "sandbox cannot reach Postgres"
expect "metadata closed" "sandbox cannot reach the metadata IP"
expect "peer-execd closed" "sandbox cannot reach another sandbox's execd (44772)"
expect "peer-task-executor closed" "sandbox cannot reach another sandbox's task-executor (5758)"
expect "satoken absent" "no ServiceAccount token in the sandbox"
expect "kernel gvisor" "sandbox runs under gVisor"

out=$(run_probe aidlc-system sys-probe '{app: probe}' "" "
try opensandbox-server http://opensandbox-server.opensandbox-system/health
port pool-execd $target 44772")
expect "opensandbox-server closed" "an aidlc-system pod other than reconciler/attach cannot reach the OpenSandbox server"
expect "pool-execd closed" "an aidlc-system pod cannot reach a sandbox's execd directly"

out=$(run_probe aidlc-system rec-probe '{app: dispatch-reconciler}' "" "
try opensandbox-server http://opensandbox-server.opensandbox-system/health")
expect "opensandbox-server open" "the reconciler's label can reach the OpenSandbox server (positive control)"

out=$(run_probe $NS vendor-probe '{aidlc.io/egress: sandbox-vendor}' gvisor "
try internet http://example.com
printf 'CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system 3128 | head -1 | grep -q ' 403 ' && echo 'proxy-denies other' || echo 'proxy-denies broken'
printf 'CONNECT cli.kiro.dev:443 HTTP/1.1\r\nHost: cli.kiro.dev\r\n\r\n' | nc -w 6 egress-proxy.aidlc-system 3128 | head -1 | grep -q ' 200 ' && echo 'proxy-allows kiro' || echo 'proxy-allows broken'")
expect "internet closed" "vendor pool cannot reach the internet directly"
expect "proxy-denies other" "egress-proxy refuses hosts outside the Kiro allowlist"
expect "proxy-allows kiro" "egress-proxy tunnels to an allowlisted Kiro host"
exit $fail
