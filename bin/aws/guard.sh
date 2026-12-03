#!/usr/bin/env bash
# Re-arms the shutdown guard on every host of the inventory and the controller: guard.sh <minutes from now>.
# Run it from your machine with the controller's credentials (CONTROLLER_ID, AWS_REGION, BUCKET set); it goes through the controller over SSM and ssh.
# Do it well before the old guard: sshd refuses logins in the last 5 minutes before a scheduled shutdown, so the hosts cannot be reached then.
# The hosts' shutdown behaviour is 'stop' (set on 2026-12-02): they stop, they are not terminated, and a stopped host loses its timer (re-arm after a start).
set -euo pipefail
. "$(dirname "$0")/common.sh"
MIN=${1:?minutes from now}
ssm --timeout 120 "K='-i /home/ubuntu/.ssh/id_ed25519 -o StrictHostKeyChecking=accept-new -o LogLevel=ERROR -o ConnectTimeout=8'; for h in \$(grep -oE 'ansible_host=[0-9.]+' $SRC/deploy/inventory-private.ini | cut -d= -f2 | sort -u); do echo \"\$h: \$(ssh \$K ubuntu@\$h 'sudo shutdown -c 2>/dev/null; sudo shutdown -h +$MIN 2>&1 | tail -1' < /dev/null 2>&1 | tr '\n' ' ')\"; done; sudo shutdown -c 2>/dev/null; echo \"controller: \$(sudo shutdown -h +$MIN 2>&1 | tail -1)\""
