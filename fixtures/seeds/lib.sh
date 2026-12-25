# Shared by the seed scripts. They act as the fixture's administrator, whose
# credentials the verifier never gets.
set -euo pipefail
seeds=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cluster=$seeds/../cluster
admin() { kubectl --kubeconfig "$cluster/.state/admin.kubeconfig" --namespace kafka "$@"; }
secret() { admin get secret "$1" -o "jsonpath={.data.$2}" | base64 -d; }
light='KAFKA_HEAP_OPTS=-Xmx64m KAFKA_JVM_PERFORMANCE_OPTS=-XX:+UseSerialGC'

# broker runs Kafka commands next to broker 0. They connect with the operator's
# own certificate, which the brokers treat as a super user. $B stands for the
# connection options.
broker() {
  { secret my-cluster-cluster-operator-certs 'cluster-operator\.key'
    secret my-cluster-cluster-operator-certs 'cluster-operator\.crt'
    echo ===
    secret my-cluster-cluster-ca-cert 'ca\.crt'
  } | admin exec -i my-cluster-dual-0 -c kafka -- env -u KAFKA_OPTS -u KAFKA_LOG4J_OPTS $light bash -ec '
    umask 077; d=$(mktemp -d); trap "rm -rf $d" EXIT
    f=me; while IFS= read -r l; do if [ "$l" = === ]; then f=ca; else echo "$l" >>$d/$f; fi; done
    printf "%s\n" security.protocol=SSL ssl.truststore.type=PEM ssl.truststore.location=$d/ca \
      ssl.keystore.type=PEM ssl.keystore.location=$d/me >$d/config
    B="--bootstrap-server $(hostname -f):9091 --command-config $d/config"
    cd /opt/kafka; eval "$1"' - "$1"
}

# again tries a command up to four times. A busy machine makes brokers answer
# too late. Use it only for changes that may be made twice.
again() {
  local n
  for n in 1 2 3; do "$@" && return; sleep 5; done
  "$@"
}

# client runs a command in a consumer's container, with that consumer's own
# client and files. $C stands for the connection options.
client() {
  admin exec "deployment/$1" -- env $light \
    C='--bootstrap-server kafka.localhost:32100 --command-config /tmp/client.properties' bash -ec "cd /opt/kafka; $2"
}

pause() {
  admin annotate "$1" strimzi.io/pause-reconciliation=true --overwrite
  admin wait "$1" --for=condition=ReconciliationPaused --timeout=5m
}
resume() {
  admin annotate "$1" strimzi.io/pause-reconciliation-
  admin wait "$1" --for=condition=Ready --timeout=10m
}

# ca_start prints when the current cluster CA certificate was made, in seconds.
ca_start() { date -d "$(secret my-cluster-cluster-ca-cert 'ca\.crt' | openssl x509 -noout -startdate | cut -d= -f2)" +%s; }

# until_past waits until a moment is six minutes ago. Verify does not judge a
# container that started within five minutes of a rotation.
until_past() { while [ "$(date +%s)" -lt $(($1 + 360)) ]; do sleep 5; done; }

ca_generation() { admin get secret my-cluster-cluster-ca-cert -o 'jsonpath={.metadata.annotations.strimzi\.io/ca-cert-generation}'; }

# rolled waits until every broker runs with the given CA certificate.
rolled() {
  local end=$((SECONDS + 2400))
  until [ "$(ca_generation)" -ge "$1" ] && [ "$(admin get pods -l strimzi.io/broker-role=true -o \
    'jsonpath={range .items[*]}{.metadata.annotations.strimzi\.io/cluster-ca-cert-generation}/{.status.containerStatuses[0].ready} {end}')" = "$1/true $1/true $1/true " ]; do
    [ $SECONDS -lt $end ] || { echo "the brokers did not get CA certificate $1" >&2; return 1; }
    sleep 5
  done
  admin wait kafka/my-cluster --for=condition=Ready --timeout=15m
  secret my-cluster-cluster-ca-cert 'ca\.crt' >"$cluster/.state/ca.crt" # what the verifier trusts
}
