#!/usr/bin/env bash
# Captures each live agent's real ACP answers into tests/fixtures/acp/<kind>.json: the agent image runs the
# adapter exactly as its Dialect starts it, against a canned llm-gateway (the dispatch image) on a private network.
# Usage: scripts/capture_acp.sh [kind ...]   (default: claude_code codex copilot kiro)
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-aidlc/agent-sandbox:dev}
GATEWAY_IMAGE=${GATEWAY_IMAGE:-aidlc/dispatch:dev}
NET=aidlc-capture
KINDS=("${@:-claude_code codex copilot kiro}")
read -r -a KINDS <<<"${KINDS[*]}"
keys=$(mktemp -d)
trap 'docker rm -f aidlc-capture-gw >/dev/null 2>&1 || true; docker network rm $NET $NET-egress >/dev/null 2>&1 || true; rm -rf "$keys"' EXIT

uv run python -m aidlc.grant "$keys" >/dev/null
chmod a+r "$keys"/*
# The gateway is all an agent can reach on the internal network. kiro-cli does not answer initialize without
# Kiro's own hosts, so it alone runs on a network with egress, with a fake key fetched the way a run fetches one.
docker network create --internal $NET >/dev/null 2>&1 || true
docker network create $NET-egress >/dev/null 2>&1 || true
docker rm -f aidlc-capture-gw >/dev/null 2>&1 || true
docker run -d --name aidlc-capture-gw --network $NET -v "$keys:/keys:ro" \
  -e GRANT_VERIFY_KEY_FILE=/keys/grant-verify.pem -e GATEWAY_CANNED_AVAILABLE=true -e KIRO_API_KEY=ksk_capture_fake \
  "$GATEWAY_IMAGE" python -m aidlc.gateway.app >/dev/null
docker network connect $NET-egress aidlc-capture-gw
mkdir -p tests/fixtures/acp
# A model each adapter offers other than its default, so the turn after the switch shows which model ran.
other_model() { case $1 in claude_code) echo opus ;; codex) echo gpt-5.5 ;; copilot) echo claude-opus-5-5 ;; *) echo auto ;; esac; }

for kind in "${KINDS[@]}"; do
  grant=$(uv run python - "$keys/grant-signing.pem" "$kind" <<'EOF'
import sys, time
from pathlib import Path
from aidlc.contracts import AgentKind
from aidlc.grant import AttemptGrant, sign
kind = AgentKind(sys.argv[2])
print(sign(AttemptGrant(task_id="capture", attempt_no=1, sandbox_id="capture", tenant="capture", agent=kind,
                        vendor_key=kind is AgentKind.KIRO, max_budget_usd=1, exp=int(time.time()) + 3600),
           Path(sys.argv[1]).read_bytes()))
EOF
)
  echo "== $kind"
  net=$NET; [[ $kind == kiro ]] && net=$NET-egress
  docker run --rm --network "$net" -v "$PWD:/repo" -e PYTHONPATH=/repo/src "$IMAGE" \
    python /repo/scripts/capture_acp.py "$kind" --gateway http://aidlc-capture-gw:8080 --grant "$grant" \
    --mode ask --prompt "[canned:shell] Write canned.txt." --steer "Steered: also say done." \
    --model "$(other_model "$kind")" --out "/repo/tests/fixtures/acp/$kind.json" \
    || echo "capture of $kind failed"
done
echo "== gateway requests"
docker logs aidlc-capture-gw 2>&1 | grep -E '"(GET|POST) ' || true
