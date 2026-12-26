#!/usr/bin/env bash
# Builds the downloads for a release into the directory given, which must be
# outside the repository: a new file in it would mark the version as changed.
set -euo pipefail
out=$1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$out"

# The licences of the libraries that are compiled in must travel with them.
{
  echo "Voight contains these libraries."
  for os in linux darwin windows; do
    GOOS=$os go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' .
  done | sort -u | while read -r path version dir; do
    found=
    for f in "$dir"/LICENSE* "$dir"/LICENCE* "$dir"/COPYING* "$dir"/NOTICE*; do
      [ -f "$f" ] || continue
      found=1
      printf '\n==== %s %s: %s ====\n\n' "$path" "$version" "$(basename "$f")"
      cat "$f"
    done
    [ -n "$found" ] || { echo "no licence file: $path" >&2; exit 1; }
  done
  printf '\n==== The Go standard library ====\n\n'
  cat "$(go env GOROOT)/LICENSE"
} > "$work/THIRD_PARTY_LICENSES.txt"

for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64; do
  os=${target%/*} arch=${target#*/}
  dir=$work/$os-$arch
  mkdir "$dir"
  cp LICENSE README.md "$work/THIRD_PARTY_LICENSES.txt" "$dir"
  name=voight_${os/darwin/macos}_$arch
  exe=voight
  [ "$os" = windows ] && exe=voight.exe
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -ldflags '-s -w' -o "$dir/$exe" .
  if [ "$os" = windows ]; then
    (cd "$dir" && zip -q "$out/$name.zip" ./*)
  else
    tar czf "$out/$name.tar.gz" -C "$dir" "$exe" LICENSE README.md THIRD_PARTY_LICENSES.txt
  fi
done
(cd "$out" && sha256sum voight_* > SHA256SUMS && cat SHA256SUMS)
