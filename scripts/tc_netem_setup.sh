#!/usr/bin/env bash
# Optional Linux Kernel-Level Network Impairment Script using `tc netem`
# Use this on Linux when you want kernel-level IP packet loss/delay on loopback (`lo`)
# instead of (or in addition to) the cross-platform Python impairment proxy.
#
# Usage:
#   sudo ./scripts/tc_netem_setup.sh weak       # 65ms delay, 15ms jitter, 10% loss
#   sudo ./scripts/tc_netem_setup.sh burst      # 90ms delay, 25ms jitter, 15% loss (25% correlation)
#   sudo ./scripts/tc_netem_setup.sh baseline   # 15ms delay, 2ms jitter, 0% loss
#   sudo ./scripts/tc_netem_setup.sh clear      # Remove all netem rules

set -euo pipefail

IFACE="${IFACE:-lo}"
MODE="${1:-help}"

clear_rules() {
  tc qdisc del dev "$IFACE" root 2>/dev/null || true
  echo "[tc_netem] Cleared qdisc rules on $IFACE"
}

case "$MODE" in
  baseline)
    clear_rules
    tc qdisc add dev "$IFACE" root netem delay 7.5ms 1ms
    echo "[tc_netem] Applied BASELINE (~15ms RTT, 0% loss) on $IFACE"
    ;;
  weak)
    clear_rules
    tc qdisc add dev "$IFACE" root netem delay 32.5ms 7.5ms distribution normal loss 5%
    echo "[tc_netem] Applied WEAK NETWORK (~65ms RTT, ~10% round-trip loss) on $IFACE"
    ;;
  burst)
    clear_rules
    tc qdisc add dev "$IFACE" root netem delay 45ms 12.5ms loss 8% 25%
    echo "[tc_netem] Applied BURST LOSS (~90ms RTT, correlated burst drop) on $IFACE"
    ;;
  clear)
    clear_rules
    ;;
  *)
    echo "Usage: sudo $0 {baseline|weak|burst|clear}"
    exit 1
    ;;
esac
