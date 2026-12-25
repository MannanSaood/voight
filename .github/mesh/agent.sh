#!/usr/bin/env bash
# Runs this machine as a part of the cluster until the server says that the tests
# are done. The server can also ask for this machine to be cut off for a while.
set -u
signal=http://$SERVER_IP:8000
until token=$(curl -fsS -m 5 "$signal/token" 2>/dev/null); do
  [ $SECONDS -lt 600 ] || { echo "the server never came"; exit 1; }
  sleep 3
done
sudo "$(command -v k3s)" agent --server "https://$SERVER_IP:6443" --token "$token" --node-name "ci-$MACHINE" \
  --node-ip "$MY_IP" --flannel-iface wg0 $TAINT >agent.log 2>&1 &
silent=0
while [ $silent -lt 60 ]; do # ten minutes without an answer means that the server is gone
  sleep 10
  if curl -fsS -m 5 "$signal/token" >/dev/null 2>&1; then silent=0; else silent=$((silent + 1)); continue; fi
  if curl -fsS -m 5 "$signal/done" >/dev/null 2>&1; then echo "the tests are done"; break; fi
  if [ ! -e was-cut ] && curl -fsS -m 5 "$signal/cut-ci-$MACHINE" >/dev/null 2>&1; then
    touch was-cut
    echo "$(date -u +%T) cut off"
    sudo ip link set wg0 down; sleep 150; sudo ip link set wg0 up
    echo "$(date -u +%T) back"
  fi
done
free -m | head -2
tail -5 agent.log
