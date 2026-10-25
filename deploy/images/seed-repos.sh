#!/bin/sh
# Seeds /repos/demo.git: a tiny Python project the stub and Claude agents work on.
set -eu
[ -d /repos/demo.git ] && exit 0
work=$(mktemp -d)
cd "$work"
git init -q -b main
mkdir -p src tests
cat > README.md <<'MD'
# demo
Sample service used by the AIDLC dispatch PoC. Each Unit adds a module under src/ with tests.
MD
cat > src/__init__.py <<'PY'
PY
cat > tests/test_smoke.py <<'PY'
def test_smoke():
    assert True
PY
cat > pyproject.toml <<'TOML'
[tool.pytest.ini_options]
pythonpath = ["."]
TOML
git -c user.name=seed -c user.email=seed@aidlc.local add -A
GIT_AUTHOR_DATE=2026-01-01T00:00:00Z GIT_COMMITTER_DATE=2026-01-01T00:00:00Z \
  git -c user.name=seed -c user.email=seed@aidlc.local commit -qm "seed demo"
git clone -q --bare "$work" /repos/demo.git
git -C /repos/demo.git config http.receivepack true
rm -rf "$work"
