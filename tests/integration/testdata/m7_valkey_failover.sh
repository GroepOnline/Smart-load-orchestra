#!/bin/sh
# Dedicated six-process loopback fixture. Never accepts a remote endpoint.
set -eu
server=${VALKEY_FIXTURE_SERVER:-valkey-server}
cli=${VALKEY_FIXTURE_CLI:-valkey-cli}
start=${VALKEY_FIXTURE_PORT:-27100}
case "$start" in ''|*[!0-9]*) echo "invalid fixture base port" >&2; exit 1;; esac
test "$start" -ge 20000
test "$start" -le 29990
tmp=$(mktemp -d)
cleanup() {
  for pid_file in "$tmp"/*.pid; do
    [ -f "$pid_file" ] || continue
    pid=$(cat "$pid_file")
    kill -TERM "$pid" 2>/dev/null || :
  done
  for pid_file in "$tmp"/*.pid; do
    [ -f "$pid_file" ] || continue
    pid=$(cat "$pid_file")
    wait "$pid" 2>/dev/null || :
  done
  rm -rf -- "$tmp"
}
trap cleanup EXIT
trap 'exit 125' INT TERM
set --
i=0
while [ "$i" -lt 6 ]; do
  port=$((start + i))
  mkdir "$tmp/$port"
  "$server" --bind 127.0.0.1 --port "$port" --dir "$tmp/$port" --cluster-enabled yes \
    --cluster-config-file nodes.conf --cluster-node-timeout 1000 --cluster-announce-ip 127.0.0.1 \
    --cluster-announce-port "$port" --save '' --appendonly yes --appendfsync always --daemonize no >"$tmp/$port.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" > "$tmp/$port.pid"
  set -- "$@" "127.0.0.1:$port"
  i=$((i + 1))
done

for pid_file in "$tmp"/*.pid; do
  port=${pid_file##*/}
  port=${port%.pid}
  pid=$(cat "$pid_file")
  i=0
  while ! "$cli" --raw -h 127.0.0.1 -p "$port" INFO server 2>/dev/null |
       tr -d '\r' | grep -qx "process_id:$pid"; do
    kill -0 "$pid" 2>/dev/null
    i=$((i + 1)); test "$i" -lt 50
    sleep 0.1
  done
done
"$cli" --cluster create "$@" --cluster-replicas 1 --cluster-yes >"$tmp/create.log" 2>&1

c() { port=$1; shift; "$cli" --raw -h 127.0.0.1 -p "$port" "$@"; }
key='{m7-takeover}:receipt'
slot=$(c "$start" CLUSTER KEYSLOT "$key")
owner=$(c "$start" CLUSTER NODES | awk -v slot="$slot" '
  $3 ~ /master/ { for(i=9;i<=NF;i++){ n=split($i,r,"-");
    if(n==2 && slot>=r[1]+0 && slot<=r[2]+0){print $1, $2; exit}
    if(n==1 && $i~/^[0-9]+$/ && slot==r[1]+0){print $1, $2; exit}
  }}')
test -n "$owner"
master_id=${owner%% *}
master_addr=${owner#* }
master_port=${master_addr#*:}
master_port=${master_port%%@*}
test -f "$tmp/$master_port.pid"
replica=$(c "$start" CLUSTER REPLICAS "$master_id" | awk 'NR==1{print $1, $2}')
test -n "$replica"
replica_id=${replica%% *}
replica_addr=${replica#* }
replica_port=${replica_addr#*:}
replica_port=${replica_port%%@*}
test -f "$tmp/$replica_port.pid"
test "$master_id" != "$replica_id"
test "$master_port" != "$replica_port"

i=0
while ! c "$replica_port" INFO replication | tr -d '\r' | grep -qx 'master_link_status:up'; do
  i=$((i + 1)); test "$i" -lt 100; sleep 0.1
done
# SET and WAITAOF share one client connection so the acknowledgement covers
# this exact write on the local AOF and the replica AOF before failover starts.
result=$(printf 'SET %s before\nWAITAOF 1 1 5000\n' "$key" | "$cli" --raw -h 127.0.0.1 -p "$master_port")
test "$result" = "$(printf 'OK\n1\n1')"
victim=$(cat "$tmp/$master_port.pid")
kill -KILL "$victim"
wait "$victim" 2>/dev/null || :
rm -- "$tmp/$master_port.pid"

i=0
until [ "$(c "$replica_port" ROLE | head -n1)" = master ] &&
      c "$replica_port" CLUSTER INFO | tr -d '\r' | grep -qx 'cluster_state:ok'; do
  i=$((i + 1)); test "$i" -lt 120; sleep 0.2
done
test "$(c "$replica_port" CLUSTER MYID)" = "$replica_id"
test "$(c "$replica_port" GET "$key")" = before
test "$(c "$replica_port" SET "$key" after)" = OK
test "$(c "$replica_port" GET "$key")" = after
printf '%s\n' 'M7 Valkey replica takeover verified: WAITAOF-acknowledged data survives and new owner accepts writes.'
