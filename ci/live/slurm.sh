#!/bin/bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Live Slurm (Debian 13's slurm-wlm 24.11) for qtop: one controller and node; jobs from three users,
# two of whose names share their first 15 characters, and a job array. Run as root in debian:trixie.
set -euo pipefail
H=$(hostname)
export DEBIAN_FRONTEND=noninteractive
apt-get -qq update >/dev/null; apt-get -qq install -y slurm-wlm munge python3 >/dev/null
USERS="biomed013 a_very_long_username_01 a_very_long_username_02"
for u in $USERS; do useradd -m "$u"; done
mkdir -p /run/munge /var/spool/slurmctld /var/spool/slurmd /var/log/slurm; chown munge: /run/munge
[ -s /etc/munge/munge.key ] || { dd if=/dev/urandom of=/etc/munge/munge.key bs=1024 count=1 2>/dev/null; chown munge: /etc/munge/munge.key; chmod 400 /etc/munge/munge.key; }
su -s /bin/bash munge -c /usr/sbin/munged
cat > /etc/slurm/slurm.conf <<CONF
ClusterName=live
SlurmctldHost=$H
SlurmUser=root
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
ProctrackType=proctrack/linuxproc
TaskPlugin=task/none
SelectType=select/cons_tres
SelectTypeParameters=CR_Core
ReturnToService=2
NodeName=$H CPUs=$(nproc) State=UNKNOWN
PartitionName=batch Nodes=ALL Default=YES MaxTime=INFINITE State=UP
CONF
echo CgroupPlugin=disabled > /etc/slurm/cgroup.conf  # no systemd or dbus in the container
slurmctld; slurmd; sleep 5; scontrol update nodename="$H" state=resume 2>/dev/null || true; sleep 3
for u in $USERS; do for n in 1 2; do su "$u" -c "cd; sbatch -o /dev/null -J job_$n --wrap 'sleep 900'" >/dev/null; done; done
su biomed013 -c "cd; sbatch -o /dev/null --array=1-3 --wrap 'sleep 900'" >/dev/null
sleep 5
squeue -r
cd /qtop
PYTHONDONTWRITEBYTECODE=1 python3 tools/live_check.py --backend slurm \
  --jobs "$(squeue -h -r -o %i | wc -l)" --nodes "$(sinfo -h -N -o %N | sort -u | wc -l)" \
  --users "$(squeue -h -O UserName:0 | tr -d ' ' | sort -u | paste -sd,)"
