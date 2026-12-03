#!/bin/bash
# Node side of an in-place etcd restore of an RKE2 cluster. One copy of this script runs on EVERY server node, as a
# transient systemd unit (so it survives the stop of rke2-server, of the kubelet and of the API server). The servers
# cannot be told what to do while the API is down, so each one follows this script on its own:
#
#   all      wait for the key "go" in ConfigMap kube-system/$CM (the controller writes it when every server is armed);
#            "abort" there, or no "go" within $ARM_TIMEOUT: leave without having changed anything.
#   joiner   stop rke2-server, end etcd and kube-apiserver; wait until the init server serves the restored data
#            (ConfigMap $CM with resetDone=$ID on the init server's API); move the etcd directory away; start
#            rke2-server; wait for the own Node to be Ready. No signal within $JOIN_TIMEOUT: start rke2-server with the
#            data it had (and keep looking: if the init server finishes later, rejoin then).
#   init     wait until etcd and the API server of every joiner are down ($PEER_TIMEOUT, else leave untouched); stop
#            rke2-server; copy the etcd directory; run `rke2 server --cluster-reset --cluster-reset-restore-path=…`
#            as a unit of its own (same environment files as rke2-server); on failure put the copy back and start
#            rke2-server with the old data; on success start rke2-server, wait for the API, write the ConfigMap with
#            restored=$ID and revBefore (etcd's revision when everything had stopped), wait until the controller has
#            moved the revision of the restored cluster past it (key "pumped", at most $PUMP_TIMEOUT), restart
#            kube-apiserver, and only then write resetDone=$ID, on which the joiners rejoin. Why: a client that was
#            not restarted watches from the resource version it had reached before the restore; the API server
#            sends it nothing until the cluster is past that version. With the revision moved and an API server
#            started after that, every such watch is answered "too old resource version" and the client lists again.
#
# Results: $DIR/result (one line: "ok" or "failed: <reason>"), $DIR/log, and, once an API answers, the key
# node.<node name> of the ConfigMap. Environment: ID ROLE INIT_IP PEERS SOURCE SNAPSHOT [ARM_TIMEOUT PEER_TIMEOUT
# RESET_TIMEOUT JOIN_TIMEOUT READY_TIMEOUT]. SNAPSHOT is checked by the controller (name characters only) before it
# gets here.
set -u
ID=${ID:?}; ROLE=${ROLE:?}; SOURCE=${SOURCE:-local}; SNAPSHOT=${SNAPSHOT:-}; INIT_IP=${INIT_IP:-}; PEERS=${PEERS:-}
ARM_TIMEOUT=${ARM_TIMEOUT:-600}; PEER_TIMEOUT=${PEER_TIMEOUT:-300}; RESET_TIMEOUT=${RESET_TIMEOUT:-600}
JOIN_TIMEOUT=${JOIN_TIMEOUT:-1500}; READY_TIMEOUT=${READY_TIMEOUT:-900}; PUMP_TIMEOUT=${PUMP_TIMEOUT:-2100}
DATA=${RKE2_DATA_DIR:-/var/lib/rancher/rke2}; DB=$DATA/server/db
DIR=/var/lib/rancher/e3-restore/$ID; CM=e3-restore-$ID
KC=/etc/rancher/rke2/rke2.yaml
export PATH=$DATA/bin:/opt/rke2/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:$PATH
NODE=$(hostname)
mkdir -p "$DIR"; exec >>"$DIR/log" 2>&1
say() { echo "$(date -u +%FT%TZ) [$ROLE $NODE] $*"; }
kc() { kubectl --kubeconfig "$KC" --request-timeout=10s "$@"; }
kci() { kubectl --kubeconfig "$KC" --server "https://$INIT_IP:6443" --request-timeout=10s "$@"; }   # the init server's API
cmkey() { "$1" -n kube-system get configmap "$CM" -o "jsonpath={.data.$2}" 2>/dev/null; }
closed() { ! timeout 3 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null; }
# report <ok|failed: reason>: the result file now, the ConfigMap key as soon as an API takes it (tried for 30 minutes:
# after a failed reset the API only answers again when the other servers have come back)
report() { echo "$1" > "$DIR/result"; say "result: $1"
  local i; for i in $(seq 1 360); do
    kc -n kube-system patch configmap "$CM" --type merge -p "{\"data\":{\"joined.${MYIP:-$NODE}\":\"1\",\"node.$NODE\":$(printf '%s' "$1" | head -c 900 | json)}}" >/dev/null 2>&1 && return 0
    kc -n kube-system create configmap "$CM" "--from-literal=node.$NODE=$(printf '%s' "$1" | head -c 900)" >/dev/null 2>&1 && return 0
    sleep 5; done; return 1; }
json() { sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/\t/ /g' | tr '\n' ' ' | sed -e 's/^/"/' -e 's/$/"/'; }
stop_server() { say "stopping rke2-server"; systemctl stop rke2-server
  # The static pods outlive the service (containers stay when the kubelet stops): etcd and the API server must go,
  # or two stopped joiners would still be a quorum of the old cluster.
  pkill -9 -x etcd; pkill -9 -x kube-apiserver; sleep 2; pkill -9 -x etcd; pkill -9 -x kube-apiserver; true; }
# etcd_revision: the revision this server's etcd is at. Read from etcd's own metrics port (no quorum is needed, so it
# works when the other servers have stopped), else with the etcdctl of the running etcd container. Prints nothing
# when neither works.
etcd_revision() { local r p
  r=$(curl -s --max-time 5 http://127.0.0.1:2381/metrics 2>/dev/null | awk '$1=="etcd_debugging_mvcc_current_revision"{printf "%d",$2}')
  if ! [ "${r:-0}" -gt 0 ] 2>/dev/null; then
    p=$(pgrep -x etcd | head -n 1); r=""
    [ -n "$p" ] && r=$(ETCDCTL_API=3 "/proc/$p/root/usr/local/bin/etcdctl" --endpoints https://127.0.0.1:2379 --command-timeout=5s \
      --cacert "$DATA/server/tls/etcd/server-ca.crt" --cert "$DATA/server/tls/etcd/client.crt" --key "$DATA/server/tls/etcd/client.key" \
      endpoint status -w json 2>/dev/null | sed -n 's/.*"revision":\([0-9][0-9]*\).*/\1/p' | head -n 1)
  fi
  [ "${r:-0}" -gt 0 ] 2>/dev/null && echo "$r"; }
# restart_apiserver: end kube-apiserver (the kubelet starts the static pod's container again) and wait until the new
# one is ready. Its watch cache then begins at the revision the cluster is at now.
restart_apiserver() { local old new end=$(( SECONDS + READY_TIMEOUT ))
  old=$(pgrep -x kube-apiserver | head -n 1); [ -n "$old" ] || { say "no kube-apiserver process to restart"; return 1; }
  say "restarting kube-apiserver (pid $old)"; kill -TERM "$old"
  while [ $SECONDS -lt $end ]; do
    new=$(pgrep -x kube-apiserver | head -n 1)
    if [ -n "$new" ] && [ "$new" != "$old" ] && kc get --raw /readyz >/dev/null 2>&1; then say "kube-apiserver is back (pid $new)"; return 0; fi
    sleep 2; done
  say "kube-apiserver did not become ready again within ${READY_TIMEOUT}s"; return 1; }
wait_node_ready() { local end=$(( SECONDS + READY_TIMEOUT ))
  while [ $SECONDS -lt $end ]; do
    [ "$(kc get node "$NODE" -o 'jsonpath={.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = True ] && return 0; sleep 5; done; return 1; }

# ---- agent node (no etcd): its kubelet watches from a resource version of the future after the restore and sees no
# change until that version is reached again (found in the lab: a new pod stayed Pending without an event for more than
# five minutes). The controller marks the Node when etcd is restored; the unit restarts rke2-agent and answers on the
# Node (a node may write its own annotations). No mark within the limit, or "abort": leave without doing anything.
if [ "$ROLE" = agent ]; then
  AK=$DATA/agent/kubelet.kubeconfig; A='jsonpath={.metadata.annotations.etcdrestore\.e3p\.io/restored}'
  say "armed (agent): id=$ID"; echo armed > "$DIR/state"
  end=$(( SECONDS + ARM_TIMEOUT + PEER_TIMEOUT + RESET_TIMEOUT + JOIN_TIMEOUT + 2 * READY_TIMEOUT ))
  while [ $SECONDS -lt $end ]; do
    v=$(kubectl --kubeconfig "$AK" --request-timeout=10s get node "$NODE" -o "$A" 2>/dev/null)
    if [ "$v" = "$ID" ]; then
      say "etcd is restored: restarting rke2-agent"; systemctl restart rke2-agent; rc=$?
      n=0; until kubectl --kubeconfig "$AK" --request-timeout=10s annotate node "$NODE" --overwrite "etcdrestore.e3p.io/restored=done-$ID" >/dev/null 2>&1; do n=$((n+1)); [ $n -gt 60 ] && break; sleep 5; done
      say "rke2-agent restarted ($rc)"; echo "ok" > "$DIR/result"; echo done > "$DIR/state"; exit 0
    fi
    [ "$v" = "abort-$ID" ] && { say "abort: nothing changed"; exit 0; }
    sleep 10
  done
  say "no mark within the limit: nothing changed"; exit 0
fi

MYIP=""; for p in $PEERS; do ip -o -4 addr show 2>/dev/null | grep -qw "$p" && MYIP=$p; done
say "armed: id=$ID source=$SOURCE snapshot=$SNAPSHOT init=$INIT_IP peers=[$PEERS]"
echo armed > "$DIR/state"
end=$(( SECONDS + ARM_TIMEOUT ))
while :; do
  [ "$(cmkey kc abort)" = true ] && { say "abort requested before the start: nothing changed"; echo "failed: aborted before the start" > "$DIR/result"; exit 0; }
  [ "$(cmkey kc go)" = true ] && break
  [ $SECONDS -ge $end ] && { say "no go within ${ARM_TIMEOUT}s: nothing changed"; echo "failed: not started within ${ARM_TIMEOUT}s" > "$DIR/result"; exit 0; }
  sleep 3
done
say "go"

# Every server must know before the first one stops: with two of three servers down nothing can be read any more
# (found in the lab: the joiners stopped before the init server had read "go"). The init server names a time 45 s
# ahead (goAt, node clocks); every server that reads it in time writes ack.<node>; 10 s before goAt each server reads
# once more and goes on only when all N acks are there. Nobody stops before goAt, so all of them read the same.
N=$(( $(echo $PEERS | wc -w) + 1 ))
leave() { say "$1: nothing changed on this node"; report "failed: $1; this server was not changed"; exit 0; }
if [ "$ROLE" = init ]; then
  GOAT=$(( $(date +%s) + 45 ))
  until kc -n kube-system patch configmap "$CM" --type merge -p "{\"data\":{\"goAt\":\"$GOAT\",\"ack.$NODE\":\"1\"}}" >/dev/null 2>&1; do
    [ "$(date +%s)" -ge $(( GOAT - 15 )) ] && leave "could not announce the start time"
    sleep 2; done
else
  end=$(( SECONDS + 120 ))
  until GOAT=$(cmkey kc goAt) && [ -n "$GOAT" ]; do [ $SECONDS -ge $end ] && leave "the init server announced no start time within 120s"; sleep 2; done
  until kc -n kube-system patch configmap "$CM" --type merge -p "{\"data\":{\"ack.$NODE\":\"1\"}}" >/dev/null 2>&1; do
    [ "$(date +%s)" -ge $(( GOAT - 15 )) ] && leave "could not acknowledge the start time in time"
    sleep 2; done
  [ "$(date +%s)" -ge $(( GOAT - 15 )) ] && leave "read the start time too late"
fi
while [ "$(date +%s)" -lt $(( GOAT - 10 )) ]; do sleep 1; done
ACKS=$(kc -n kube-system get configmap "$CM" -o json 2>/dev/null | grep -c '"ack\.')
[ "$ACKS" = "$N" ] || leave "only $ACKS of $N servers acknowledged the start"
while [ "$(date +%s)" -lt "$GOAT" ]; do sleep 1; done
say "all $N servers acknowledged; starting"

if [ "$ROLE" = joiner ]; then
  echo stopped > "$DIR/state"; stop_server
  end=$(( SECONDS + JOIN_TIMEOUT )); fellback=0
  while [ "$(cmkey kci resetDone)" != "$ID" ]; do
    # The init server serves the restored data and waits for the controller to move the revision forward: that is not
    # a reason to go back to the data from before, however long it takes.
    [ $fellback = 0 ] && [ "$(cmkey kci restored)" = "$ID" ] && end=$(( SECONDS + JOIN_TIMEOUT ))
    if [ $SECONDS -ge $end ] && [ $fellback = 0 ]; then
      say "the init server did not serve the restored data within ${JOIN_TIMEOUT}s: starting rke2-server with the data this node had"
      systemctl start --no-block rke2-server; fellback=1; echo fellback > "$DIR/state"
      echo "failed: the init server did not finish within ${JOIN_TIMEOUT}s; rke2-server started again with the data from before" > "$DIR/result"
      # Say so as soon as the old cluster answers again, then keep looking for a late init server.
      wait_node_ready; report "$(cat "$DIR/result")"
    fi
    [ $SECONDS -ge $(( end + JOIN_TIMEOUT )) ] && { say "giving up"; exit 1; }
    sleep 5
  done
  # One server joins at a time (found in the lab: two servers joining at once left learner entries in etcd's
  # membership that made the next restart of the servers unstable). The order is the order of PEERS; a server waits
  # for the one before it to report (joined.<ip>), at most READY_TIMEOUT.
  PREV=""; for p in $PEERS; do [ "$p" = "$MYIP" ] && break; PREV=$p; done
  if [ -n "$PREV" ] && [ -n "$MYIP" ]; then
    say "waiting for server $PREV to have joined"
    wend=$(( SECONDS + READY_TIMEOUT ))
    until kci -n kube-system get configmap "$CM" -o json 2>/dev/null | grep -q "\"joined\.$PREV\""; do
      [ $SECONDS -ge $wend ] && { say "server $PREV did not report within ${READY_TIMEOUT}s; joining anyway"; break; }
      sleep 5; done
  fi
  say "the init server serves the restored data: rejoining with an empty etcd directory"
  [ $fellback = 1 ] && stop_server
  rm -rf "$DB"/etcd-old-e3-*; [ -d "$DB/etcd" ] && mv "$DB/etcd" "$DB/etcd-old-e3-$ID"
  rm -f "$DB/reset-flag"
  # A server without "server:" in its configuration (the cluster's first one) would found a new cluster from an empty
  # etcd directory: for the rejoin it is pointed at the init server. Removed again once the node is back (a server
  # with etcd data does not join).
  JOINCFG=/etc/rancher/rke2/config.yaml.d/99-e3-restore-join.yaml
  if ! grep -qs '^server:' /etc/rancher/rke2/config.yaml /etc/rancher/rke2/config.yaml.d/*.yaml; then
    say "no server: in the configuration; joining https://$INIT_IP:9345 through $JOINCFG"
    mkdir -p /etc/rancher/rke2/config.yaml.d; ( umask 077; echo "server: https://$INIT_IP:9345" > "$JOINCFG" )
  fi
  echo rejoining > "$DIR/state"; systemctl start --no-block rke2-server
  if wait_node_ready; then rm -f "$JOINCFG"; report ok; echo done > "$DIR/state"; exit 0; fi
  report "failed: rke2-server did not bring node $NODE to Ready within ${READY_TIMEOUT}s after rejoining"; exit 1
fi

# ---- init (also the only server of a single-server cluster) ----
end=$(( SECONDS + PEER_TIMEOUT ))
for p in $PEERS; do
  until closed "$p" 2380 && closed "$p" 6443; do
    [ $SECONDS -ge $end ] && { say "server $p still runs etcd or the API server after ${PEER_TIMEOUT}s: not starting"; report "failed: server $p did not stop within ${PEER_TIMEOUT}s; this server was not changed"; exit 1; }
    sleep 3; done
  say "server $p is down"
done
RKE2=$(command -v rke2) || { report "failed: no rke2 binary on $NODE"; exit 1; }
# Every other server is down, so nothing can be written any more: this is the last revision a client can have seen
# (but for entries the other servers had committed and this one had not applied when they stopped; the controller
# adds a margin).
REVB=$(etcd_revision); say "etcd revision before the restore: ${REVB:-unknown}"
echo stopped > "$DIR/state"; stop_server
rm -rf "$DIR/etcd-before"; cp -a "$DB/etcd" "$DIR/etcd-before" || { say "cannot copy the etcd directory"; systemctl start --no-block rke2-server; report "failed: could not copy the etcd directory before the restore; rke2-server started again unchanged"; exit 1; }
rm -f "$DB/reset-flag"
case "$SOURCE" in
  s3) ARGS="--etcd-s3 --cluster-reset-restore-path=$SNAPSHOT" ;;
  *)  ARGS="--etcd-s3=false --cluster-reset-restore-path=$SNAPSHOT" ;;
esac
# The reset refuses a configuration with "server:" (every server that joined has it): it runs from a copy without it.
CFG=/etc/rancher/rke2/config.yaml; ( umask 077; rm -rf "$DIR/cfg"; mkdir -p "$DIR/cfg"
  sed -e '/^server:/d' "$CFG" > "$DIR/cfg/config.yaml"
  if [ -d "$CFG.d" ]; then mkdir "$DIR/cfg/config.yaml.d"; for f in "$CFG.d"/*.yaml; do [ -e "$f" ] && sed -e '/^server:/d' "$f" > "$DIR/cfg/config.yaml.d/$(basename "$f")"; done; fi )
ARGS="--config $DIR/cfg/config.yaml $ARGS"
U=e3-restore-reset-$ID
say "running: rke2 server --cluster-reset $ARGS (unit $U, limit ${RESET_TIMEOUT}s)"
echo resetting > "$DIR/state"; SINCE=$(date +%s)
# The reset runs as a unit of its own so that systemd starts the rke2 binary as it starts rke2-server (same SELinux
# transition, same environment files).
systemd-run --quiet --wait --collect --unit "$U" -p Type=exec -p RuntimeMaxSec="$RESET_TIMEOUT" -p KillMode=mixed \
  -p EnvironmentFile=-/etc/default/rke2-server -p EnvironmentFile=-/etc/sysconfig/rke2-server \
  -p EnvironmentFile=-/usr/local/lib/systemd/system/rke2-server.env -p EnvironmentFile=-/usr/lib/systemd/system/rke2-server.env \
  -p EnvironmentFile=-/opt/rke2/lib/systemd/system/rke2-server.env \
  "$RKE2" server --cluster-reset $ARGS
rc=$?
journalctl -u "$U" --since "@$SINCE" --no-pager -o cat > "$DIR/reset.log" 2>/dev/null
rm -rf "$DIR/cfg"
say "reset ended with $rc; $(wc -l < "$DIR/reset.log") lines in $DIR/reset.log"
if [ $rc -ne 0 ] || ! grep -q "has been reset" "$DIR/reset.log"; then
  why=$(grep -E 'level=(fatal|error)' "$DIR/reset.log" | tail -1 | sed -e 's/^time="[^"]*" //' | head -c 600)
  [ -n "$why" ] || why="rke2 server --cluster-reset ended with $rc"
  say "reset failed: putting the etcd directory back"
  pkill -9 -x etcd; rm -rf "$DB/etcd"; cp -a "$DIR/etcd-before" "$DB/etcd"; rm -f "$DB/reset-flag"
  systemctl start --no-block rke2-server; echo rolledback > "$DIR/state"
  report "failed: $why; the etcd directory from before was put back and rke2-server started again"; exit 1
fi
echo starting > "$DIR/state"; systemctl start --no-block rke2-server
end=$(( SECONDS + READY_TIMEOUT ))
until kc get --raw /readyz >/dev/null 2>&1; do
  [ $SECONDS -ge $end ] && { report "failed: the API server did not become ready within ${READY_TIMEOUT}s after the reset"; exit 1; }
  sleep 3; done
say "API ready with the restored data"
until kc -n kube-system create configmap "$CM" "--from-literal=restored=$ID" "--from-literal=snapshot=$SNAPSHOT" "--from-literal=revBefore=${REVB:-0}" >/dev/null 2>&1 \
   || kc -n kube-system patch configmap "$CM" --type merge -p "{\"data\":{\"restored\":\"$ID\",\"revBefore\":\"${REVB:-0}\"}}" >/dev/null 2>&1; do
  [ $SECONDS -ge $end ] && { report "failed: could not write ConfigMap $CM after the reset"; exit 1; }
  sleep 3; done
# The controller moves the revision of the restored cluster past $REVB and answers with the key "pumped": the id when
# it got there, anything else when it gave up. No answer within the limit: go on without (the result says so).
echo pumping > "$DIR/state"; pend=$(( SECONDS + PUMP_TIMEOUT )); PUMPED=""
until PUMPED=$(cmkey kc pumped) && [ -n "$PUMPED" ]; do
  [ $SECONDS -ge $pend ] && { PUMPED="no-answer"; break; }
  sleep 3; done
say "revision moved by the controller: $PUMPED (now $(etcd_revision))"
if [ "$PUMPED" = "$ID" ]; then restart_apiserver || PUMPED="apiserver-not-restarted"; fi
end=$(( SECONDS + READY_TIMEOUT ))
until kc -n kube-system patch configmap "$CM" --type merge -p "{\"data\":{\"resetDone\":\"$ID\",\"pumpSeen\":\"$PUMPED\"}}" >/dev/null 2>&1; do
  [ $SECONDS -ge $end ] && { report "failed: could not write ConfigMap $CM after the reset"; exit 1; }
  sleep 3; done
if wait_node_ready; then
  # Keep the newest of RKE2's own copies of replaced data (server/db/etcd-old-<time>), drop older ones and ours.
  ls -1d "$DB"/etcd-old-* 2>/dev/null | sort | head -n -1 | while read -r d; do rm -rf "$d"; done
  rm -rf "$DIR/etcd-before"; report ok; echo done > "$DIR/state"; exit 0
fi
report "failed: node $NODE not Ready within ${READY_TIMEOUT}s after the reset"; exit 1
