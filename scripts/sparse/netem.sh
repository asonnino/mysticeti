#!/bin/bash
# Copyright (c) Mysten Labs, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Delay, jitter, loss and a rate limit on the local testbed's traffic, with macOS dummynet.
#
# Every packet a replica sends over loopback, TCP or UDP, to or from a replica's listening port
# (1500 to 1500 + nodes - 1), passes once through a dummynet pipe as it leaves lo0: the delay is
# one way, so a round trip takes twice it. Jitter spreads the packets over four pipes of delays
# delay - jitter, delay - jitter/3, delay + jitter/3 and delay + jitter, chosen at random per
# packet (packets of one connection may reorder). Loss drops each packet with the probability
# given. A rate limit applies to all the testbed's traffic together, per pipe.
#
# The rules live in their own pf anchor, com.apple/mysticeti-netem, which the default
# /etc/pf.conf already evaluates; /etc/pf.conf is not changed. Needs root.
#
#   sudo scripts/sparse/netem.sh on --delay 25 [--jitter 10] [--loss 0.01] [--rate 1000]
#                                    [--nodes 10] [--mtu 1500]
#   sudo scripts/sparse/netem.sh off
#   sudo scripts/sparse/netem.sh status
#
# --delay and --jitter in ms, --loss a probability, --rate in Mbit/s, --mtu sets lo0's MTU
# (16384 by default on macOS) until `off`.

set -euo pipefail

ANCHOR="com.apple/mysticeti-netem"
FIRST_PORT=1500
FIRST_PIPE=1500
STATE="${NETEM_STATE:-/var/run/mysticeti-netem}"
DEFAULT_MTU=16384

usage() {
    sed -n '17,23p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
}

need_root() {
    if [ "$(id -u)" -ne 0 ]; then
        echo "netem.sh: needs root; run it with sudo" >&2
        exit 1
    fi
}

number() {
    if ! [[ "$2" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
        echo "netem.sh: $1 must be a number, not '$2'" >&2
        exit 2
    fi
}

off() {
    pfctl -a "$ANCHOR" -F all 2>/dev/null || true
    if [ -f "$STATE/pipes" ]; then
        while read -r pipe; do
            dnctl pipe delete "$pipe" 2>/dev/null || true
        done <"$STATE/pipes"
    fi
    if [ -f "$STATE/token" ]; then
        pfctl -X "$(cat "$STATE/token")" 2>/dev/null || true
    fi
    if [ -f "$STATE/mtu" ]; then
        ifconfig lo0 mtu "$(cat "$STATE/mtu")"
    fi
    rm -rf "${STATE:?}"
}

on() {
    local delay="" jitter=0 loss=0 rate="" nodes=10 mtu=""
    while [ $# -gt 0 ]; do
        case "$1" in
        --delay) delay="$2" ;;
        --jitter) jitter="$2" ;;
        --loss) loss="$2" ;;
        --rate) rate="$2" ;;
        --nodes) nodes="$2" ;;
        --mtu) mtu="$2" ;;
        *) usage ;;
        esac
        shift 2
    done
    [ -n "$delay" ] || usage
    for value in "delay:$delay" "jitter:$jitter" "loss:$loss" "nodes:$nodes" ${rate:+"rate:$rate"} ${mtu:+"mtu:$mtu"}; do
        number "${value%%:*}" "${value#*:}"
    done
    if ! awk -v p="$loss" 'BEGIN { exit !(p >= 0 && p < 1) }'; then
        echo "netem.sh: loss must be in [0, 1)" >&2
        exit 2
    fi

    off
    mkdir -p "$STATE"
    local ports="$FIRST_PORT:$((FIRST_PORT + nodes - 1))"

    # One pipe without jitter, four with: delays and the share of the remaining packets each
    # takes, so that each takes a quarter of all.
    local delays shares
    if awk -v j="$jitter" 'BEGIN { exit !(j == 0) }'; then
        delays=("$delay")
        shares=("")
    else
        delays=()
        for offset in -1 -0.3333 0.3333 1; do
            delays+=("$(awk -v d="$delay" -v j="$jitter" -v o="$offset" \
                'BEGIN { x = d + o * j; printf "%d", (x < 0 ? 0 : x) + 0.5 }')")
        done
        shares=("25%" "33.33%" "50%" "")
    fi

    local rules="" pipe
    for i in "${!delays[@]}"; do
        pipe=$((FIRST_PIPE + i))
        echo "$pipe" >>"$STATE/pipes"
        local config=(delay "${delays[$i]}" plr "$loss")
        if [ -n "$rate" ]; then
            config+=(bw "${rate}Mbit/s" queue 100)
        fi
        dnctl pipe "$pipe" config "${config[@]}"
        local share="${shares[$i]:+probability ${shares[$i]} }"
        # To a listening port (TCP and UDP), and back from one (TCP): one rule per packet.
        rules+="dummynet out quick on lo0 proto { tcp udp } from any to any port $ports ${share}pipe $pipe"$'\n'
        rules+="dummynet out quick on lo0 proto tcp from any port $ports to any ${share}pipe $pipe"$'\n'
    done
    local loaded
    if ! loaded=$(printf '%s' "$rules" | pfctl -a "$ANCHOR" -f - 2>&1); then
        echo "$loaded" >&2
        off
        exit 1
    fi
    pfctl -E 2>&1 | sed -n 's/^Token : //p' >"$STATE/token"

    if [ -n "$mtu" ]; then
        ifconfig lo0 | sed -n 's/.*mtu \([0-9]*\).*/\1/p' | head -1 >"$STATE/mtu"
        ifconfig lo0 mtu "$mtu"
    fi
    echo "netem on: ports $ports, one-way delay ${delays[*]} ms, loss $loss${rate:+, rate $rate Mbit/s per pipe}${mtu:+, lo0 mtu $mtu}"
}

status() {
    echo "pf anchor $ANCHOR:"
    pfctl -a "$ANCHOR" -s rules 2>/dev/null || true
    if [ -f "$STATE/pipes" ]; then
        echo "dummynet pipes:"
        while read -r pipe; do
            dnctl pipe show "$pipe"
        done <"$STATE/pipes"
    else
        echo "netem off"
    fi
    ifconfig lo0 | head -1
}

[ $# -ge 1 ] || usage
command="$1"
shift
need_root
case "$command" in
on) on "$@" ;;
off)
    off
    echo "netem off; lo0 mtu $(ifconfig lo0 | sed -n 's/.*mtu \([0-9]*\).*/\1/p' | head -1) (default $DEFAULT_MTU)"
    ;;
status) status ;;
*) usage ;;
esac
