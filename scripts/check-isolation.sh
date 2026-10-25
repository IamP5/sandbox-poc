#!/usr/bin/env bash
# Proves the sandbox namespace's guardrails on the live cluster. Exit 0 only if every check holds.
set -uo pipefail
NS=aidlc-sandboxes
fail=0
pass() { echo "PASS  $1"; }
bad() { echo "FAIL  $1"; fail=1; }

if kubectl -n $NS run priv-probe --restart=Never --image=busybox:1.36 \
     --overrides='{"spec":{"containers":[{"name":"p","image":"busybox:1.36","securityContext":{"privileged":true}}]}}' \
     --dry-run=server -o name >/dev/null 2>&1; then
  bad "privileged pod admitted in $NS"
else
  pass "privileged pod rejected by Pod Security (restricted)"
fi

if kubectl -n $NS run runc-probe --restart=Never --image=busybox:1.36 --dry-run=server -o name \
     --overrides='{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":10001,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"p","image":"busybox:1.36","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}' \
     >/dev/null 2>&1; then
  bad "pod without gVisor admitted in $NS"
else
  pass "pod without runtimeClassName gvisor rejected by admission policy"
fi

# Same labels, runtime and security context as a real sandbox pod.
kubectl -n $NS delete pod net-probe --ignore-not-found >/dev/null
kubectl -n $NS apply -f - >/dev/null <<'EOF'
apiVersion: v1
kind: Pod
metadata: {name: net-probe, labels: {aidlc.io/egress: sandbox}}
spec:
  runtimeClassName: gvisor
  restartPolicy: Never
  serviceAccountName: sandbox-runner
  automountServiceAccountToken: false
  enableServiceLinks: false
  securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: probe
      image: busybox:1.36
      command: [sh, -c]
      args:
        - |
          sleep 4
          try() { if wget -q -T 4 -O /dev/null "$2" 2>/dev/null; then echo "$1 open"; else echo "$1 closed"; fi; }
          try git-server http://git-server.aidlc-system:8080/healthz
          try ingest http://dispatch-api.aidlc-system:8081/healthz
          try internet http://example.com
          try apiserver https://kubernetes.default.svc
          try dispatch-public http://dispatch-api.aidlc-system:8080/healthz
          nc -z -w 4 postgres.aidlc-system 5432 && echo "postgres open" || echo "postgres closed"
          nc -z -w 4 169.254.169.254 80 && echo "metadata open" || echo "metadata closed"
          ls /var/run/secrets/kubernetes.io/serviceaccount 2>/dev/null && echo "satoken present" || echo "satoken absent"
          dmesg 2>/dev/null | grep -q gVisor && echo "kernel gvisor" || echo "kernel host"
      securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
EOF
kubectl -n $NS wait --for=jsonpath='{.status.phase}'=Succeeded pod/net-probe --timeout=120s >/dev/null
out=$(kubectl -n $NS logs net-probe)
kubectl -n $NS delete pod net-probe >/dev/null

expect() { grep -qx "$1" <<<"$out" && pass "$2" || bad "$2 (got: $(grep "^${1%% *} " <<<"$out"))"; }
expect "git-server open" "sandbox can clone from git-server"
expect "ingest open" "sandbox can reach ingest"
expect "internet closed" "sandbox cannot reach the internet"
expect "apiserver closed" "sandbox cannot reach the kube-apiserver"
expect "dispatch-public closed" "sandbox cannot reach the public dispatch API"
expect "postgres closed" "sandbox cannot reach Postgres"
expect "metadata closed" "sandbox cannot reach the metadata IP"
expect "satoken absent" "no ServiceAccount token in the sandbox"
expect "kernel gvisor" "sandbox runs under gVisor"
exit $fail
