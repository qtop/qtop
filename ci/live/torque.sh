#!/bin/bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Live Torque (EPEL 9, 6.1.3) for qtop: one server, mom and scheduler; jobs from three users, two
# of whose names share their first 15 characters, and a job array. Run as root in almalinux:9.
set -euo pipefail
H=$(hostname)
dnf -q -y install epel-release >/dev/null
dnf -q -y install torque torque-server torque-mom torque-scheduler torque-client munge python3 procps-ng >/dev/null
USERS="biomed013 a_very_long_username_01 a_very_long_username_02"
for u in $USERS; do useradd -m "$u"; done
dd if=/dev/urandom of=/etc/munge/munge.key bs=1024 count=1 2>/dev/null; chown munge: /etc/munge/munge.key; chmod 400 /etc/munge/munge.key
mkdir -p /run/munge; chown munge: /run/munge; su -s /bin/bash munge -c /usr/sbin/munged
T=/var/lib/torque
mkdir -p $T/{checkpoint,undelivered,spool,aux,mom_priv/jobs,server_priv/{jobs,queues,acl_svr,acl_users,acl_groups,acl_hosts,arrays,accounting,hostlist,credentials,disallowed_types}}
chmod 1777 $T/spool $T/undelivered
echo "$H" > $T/server_name; echo "$H np=4" > $T/server_priv/nodes; echo "\$pbsserver $H" > $T/mom_priv/config
trqauthd; sleep 1; { yes || true; } | pbs_server -t create >/dev/null 2>&1; sleep 3
for c in 'create queue batch queue_type=execution' 'set queue batch enabled=true' 'set queue batch started=true' \
         'set server default_queue=batch' 'set server scheduling=true' "set server submit_hosts=$H" "create node $H np=4"; do qmgr -c "$c"; done
pbs_mom; pbs_sched; sleep 10
for u in $USERS; do for n in 1 2; do su "$u" -c "cd; echo sleep 900 | qsub -N job_$n" >/dev/null; done; done
su biomed013 -c "cd; echo sleep 900 | qsub -t 1-3" >/dev/null
sleep 5; for job in $(qstat | awk 'NR > 2 {print $1}' | head -3); do qrun "$job" 2>/dev/null || true; done; sleep 4
qstat -t
cd /qtop
PYTHONDONTWRITEBYTECODE=1 python3 tools/live_check.py --backend pbs \
  --jobs "$(qstat -f -t | grep -c '^Job Id:')" --nodes "$(pbsnodes -a | grep -c '^[^ ]')" \
  --users "$(qstat -f -t | sed -n 's/^ *Job_Owner = \([^@]*\)@.*/\1/p' | sort -u | paste -sd,)"
