#!/usr/bin/env bash
# Pull the latest hubby, rebuild, and restart the service. Never waits for a password:
# anything that would prompt fails right away instead.
# Usage: ~/hubby/scripts/update.sh [--force]   (--force rebuilds even with no new commits)
set -euo pipefail
cd "$(dirname "$0")/.."

export GIT_TERMINAL_PROMPT=0                    # no username/password prompts over HTTPS
export GIT_SSH_COMMAND="ssh -o BatchMode=yes"   # no SSH passphrase or host-key prompts
source "$HOME/.cargo/env" 2>/dev/null || true   # cargo isn't on PATH in cron/non-login shells

before=$(git rev-parse HEAD)
git pull --ff-only
if [ "$before" = "$(git rev-parse HEAD)" ] && [ "${1:-}" != "--force" ]; then
  echo "Already up to date."
  exit 0
fi

cargo build --release
sudo -n systemctl restart hubby                 # -n: fail instead of asking for a password
echo "Updated to $(git log --oneline -1)"
