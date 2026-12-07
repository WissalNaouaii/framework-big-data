#!/usr/bin/env bash
# install-python.sh - Install python3 inside a bde2020 Hadoop container.
#
# Why: Hadoop Streaming runs our Python mappers/reducers *on the NodeManagers*,
# but the bde2020 images (Debian 9 "stretch") ship without Python.
# Debian 9 is end-of-life, so its packages moved to archive.debian.org:
# we rewrite the apt sources before installing.
#
# Usage (from the Windows host, repo root), once after `docker compose up -d`:
#   foreach ($c in 'namenode','nodemanager1','nodemanager2') {
#     docker cp docker/install-python.sh "${c}:/tmp/install-python.sh"
#     docker exec $c bash /tmp/install-python.sh
#   }
# The installation survives `docker compose stop/start` but NOT `down`
# (a recreated container starts again from the original image).

set -e

if command -v python3 >/dev/null 2>&1; then
  echo "[$(hostname)] python3 already installed: $(python3 --version 2>&1)"
  exit 0
fi

cat > /etc/apt/sources.list <<'EOF'
deb http://archive.debian.org/debian stretch main
deb http://archive.debian.org/debian-security stretch/updates main
EOF

# Archived repositories have expired Release signatures: accept them.
apt-get -o Acquire::Check-Valid-Until=false update -qq
apt-get install -y -qq --no-install-recommends python3 >/dev/null

echo "[$(hostname)] installed: $(python3 --version 2>&1)"
