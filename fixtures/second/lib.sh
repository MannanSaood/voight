# Shared by the scripts of the Juju fixture. The administrator's credential stays
# in the juju client. The verifier's is in .state, which Git ignores.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
controller=voight-second
model=voight
umask 077

on() { juju "$1" -m "$controller:admin/$model" "${@:2}"; }

# until_true <seconds> <what> <command...>
until_true() {
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do
    if [ $SECONDS -gt $end ]; then
      echo "gave up waiting: $what" >&2
      on status >&2 || true
      exit 1
    fi
    sleep 3
  done
}

# pack <name> writes .state/<name>.charm. The two charms differ in
# their name and in the side of the relation that they take.
pack() {
  local side=provides dir
  [ "$1" = sender ] || side=requires
  dir=.state/$1-charm
  rm -rf "$dir" ".state/$1.charm"
  mkdir -p "$dir"
  cp charm/dispatch charm/manifest.yaml "$dir/"
  chmod 755 "$dir/dispatch"
  printf 'name: %s\nsummary: A test charm that does nothing\ndescription: A test charm that does nothing\n%s:\n  link:\n    interface: voight-link\n  extra:\n    interface: voight-link\n' "$1" "$side" > "$dir/metadata.yaml"
  (cd "$dir" && zip -qr "../$1.charm" .)
}

idle() {
  on status --format json | jq -e '[.applications[].units // {} | .[]] as $u | ($u | length) == 2
    and all($u[]; ."juju-status".current == "idle" and ."workload-status".current == "active")' >/dev/null
}

# joined <unit> <other unit> is true if the first is in the extra relation. Juju
# shows that with the second.
joined() {
  on show-unit "$2" --format json | jq -e --arg u "$1" --arg o "$2" \
    'any(.[$o]."relation-info"[]?; .endpoint == "extra" and ."related-units"[$u]."in-scope" == true)' >/dev/null
}

# agent <stop|start> acts on the agent of the machine that runs sender/0. It is
# this fixture's own container.
agent() {
  local number instance
  number=$(on status --format json | jq -r '.applications.sender.units["sender/0"].machine')
  instance=$(on status --format json | jq -r --arg n "$number" '.machines[$n]."instance-id"')
  # shellcheck disable=SC2016
  lxc exec "$instance" -- bash -c 'units=$(systemctl list-unit-files --no-legend --plain "juju*" | cut -d" " -f1)
    [ -n "$units" ] || { echo "no juju agent here:" >&2; systemctl list-units --all --plain | grep -i juju >&2; exit 1; }
    systemctl "$1" $units' agent "$1"
}
