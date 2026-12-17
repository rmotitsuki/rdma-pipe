#!/bin/sh
# nic_counters.sh - snapshot RDMA / NIC counters, or show what changed.
#
#   tools/nic_counters.sh snap > /tmp/before
#   ... run the transfer ...
#   tools/nic_counters.sh snap > /tmp/after
#   tools/nic_counters.sh diff /tmp/before /tmp/after
#
# Covers /sys/class/infiniband/*/ports/*/{counters,hw_counters} (out_of_buffer,
# out_of_sequence, packet_seq_err, np_ecn_marked_roce_packets, np_cnp_sent,
# rp_cnp_handled, ...) and `ethtool -S` of every interface (discards, pause
# frames, per-priority counters). Run it as root for ethtool on VFs.
set -e
case "$1" in
  snap)
    for f in /sys/class/infiniband/*/ports/*/counters/* /sys/class/infiniband/*/ports/*/hw_counters/*; do
      [ -r "$f" ] || continue
      v=$(cat "$f" 2>/dev/null) || continue
      echo "${f#/sys/class/infiniband/} $v"
    done
    for i in $(ls /sys/class/net); do
      ethtool -S "$i" 2>/dev/null | awk -v i="$i" 'NF == 2 && $2 ~ /^[0-9]+$/ { sub(":", "", $1); print i "/" $1, $2 }'
    done
    ;;
  diff)
    [ -r "$2" ] && [ -r "$3" ] || { echo "usage: $0 diff BEFORE AFTER" >&2; exit 1; }
    awk 'NR == FNR { a[$1] = $2; next } ($1 in a) && $2 != a[$1] { printf "%-70s %16d\n", $1, $2 - a[$1] }' "$2" "$3"
    ;;
  *)
    echo "usage: $0 snap | diff BEFORE AFTER" >&2; exit 1 ;;
esac
