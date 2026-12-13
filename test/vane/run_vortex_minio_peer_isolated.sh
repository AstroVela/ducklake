#!/usr/bin/env bash
# Linux, two allowed CPUs. The parent never changes the host network.
set -euo pipefail
umask 077
if [[ $# != 5 || ( $3 != 1500 && $3 != 65535 ) ]]; then
    echo "Usage: $0 PYTHON MINIO {1500|65535} NEW_DIRECTORY {4|8|16|32|SQL_REPORT_PATH}" >&2
    exit 2
fi
tool=$(dirname "$(realpath "$0")")/vortex_minio_peer.py
exec unshare --map-user="$(id -u)" --map-group="$(id -g)" --net --keep-caps \
    bash -e -u -o pipefail -s -- "$tool" "$@" <<'ISOLATED'
tool=$1 python=$2 minio=$3 mtu=$4 out=$5
case $6 in
    4|8|16|32) workload=(--groups "$6") ;;
    *) test -f "$6"; workload=(--trace "$6") ;;
esac
read -r client_cpu server_cpu extra < <("$python" -I -B -c 'import os; print(*sorted(os.sched_getaffinity(0)))')
[[ -n $server_cpu && -z $extra ]] || { echo "Restrict affinity to two CPUs" >&2; exit 2; }
mkdir -m700 -- "$out"
ip link set lo up
unshare --net sleep 2100 &
peer=$!
server=
client=
cleanup() {
    trap '' INT TERM HUP
    if [[ -n $client ]]; then
        kill -TERM "$client" 2>/dev/null || true
        wait "$client" || true
    fi
    if [[ -n $server ]]; then
        kill -TERM "$server" 2>/dev/null || true
        wait "$server" || true
    fi
    kill "$peer" 2>/dev/null || true
    wait "$peer" || true
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
for i in {1..100}; do
    kill -0 "$peer"
    [[ $(readlink "/proc/$peer/ns/net") != "$(readlink /proc/self/ns/net)" ]] && break
    sleep .02
done
[[ $(readlink "/proc/$peer/ns/net") != "$(readlink /proc/self/ns/net)" ]]
remote=(nsenter -t "$peer" --net --)
ip link add dlclient type veth peer name dlminio netns "$peer"
ip address add 192.0.2.1/30 dev dlclient
ip link set dlclient mtu "$mtu" up
"${remote[@]}" ip link set lo up
"${remote[@]}" ip address add 192.0.2.2/30 dev dlminio
"${remote[@]}" ip link set dlminio mtu "$mtu" up
[[ -z $(ip route show default) && -z $("${remote[@]}" ip route show default) ]]
"${remote[@]}" taskset -c "$server_cpu" "$python" -I -B "$tool" serve \
    --minio "$minio" --address 192.0.2.2 --output-dir "$out/server" &
server=$!
session=$out/server/session.json
for i in {1..300}; do
    [[ -f $session ]] && break
    kill -0 "$server"
    sleep .2
done
[[ -f $session && $(readlink "/proc/$server/ns/net") == "$(readlink "/proc/$peer/ns/net")" ]]
run_client() {
    # wait is interruptible even if the caller signals only the wrapper PID.
    taskset -c "$client_cpu" "$python" -I -B "$tool" run --session-file "$session" "${workload[@]}" "$@" &
    client=$!
    wait "$client"
    client=
}
run_client --output-dir "$out/plain"
run_client --output-dir "$out/diagnostic" --profile-body
# Simulate closing the foreground SSH terminal while the peer is serving.
kill -HUP "$server"
wait "$server"
server=
[[ ! -e $session && ! -e $out/server/objects && ! -e $out/server/service ]]
"$python" -I -B - "$out" "$mtu" <<'CHECK'
import json
from pathlib import Path
import sys
out = Path(sys.argv[1])
server, plain, diagnostic = [json.loads((out / k / "report.json").read_text())
                             for k in ("server", "plain", "diagnostic")]
assert all(r["status"] == "passed" for r in (server, plain, diagnostic))
assert server["minio_exit_code"] == 0 and server["read_only_controls"] == "passed"
assert not plain["profile_body"] and diagnostic["profile_body"]
assert server["certificate_sha256"] == plain["certificate_sha256"] == diagnostic["certificate_sha256"]
assert plain["plan_sha256"] == diagnostic["plan_sha256"]
for report in (plain, diagnostic):
    assert report["cpus"] != server["cpus"]
    for r in report["rounds"]:
        assert all(arm["path_mtu"] == [int(sys.argv[2])] for arm in r["summary"].values())
        print(json.dumps(r["summary"]))
CHECK
ISOLATED
