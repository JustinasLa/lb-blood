#!/bin/sh
# Installs the pinned Blood toolchain on a CI runner: install-blood.sh PLATFORM SHA256
set -eu
version=0.0.24
file=blood-$version-$1.tar.gz
dir=${RUNNER_TEMP:?}/blood
mkdir -p "$dir"
curl -fsSL --retry 3 -o "$dir/$file" "https://github.com/anomalyco/blood/releases/download/v$version/$file"
echo "$2  $dir/$file" | sha256sum -c -
mkdir "$dir/toolchain"
tar -xzf "$dir/$file" -C "$dir/toolchain" --strip-components=1
echo "$dir/toolchain" >> "$GITHUB_PATH"
