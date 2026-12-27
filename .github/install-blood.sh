#!/bin/sh
# Installs the pinned Blood toolchain on a CI runner and puts it on PATH.
set -eu
version=0.0.24
case $(uname -sm) in
"Linux x86_64") file=linux-x86_64.tar.gz sum=e17a873659d8efbc8b772a50fdfda5d4caa34918f03d69b7bbc519028aceda94 ;;
"Linux aarch64") file=linux-arm64.tar.gz sum=668b100fa33ad18a6ecd06977bf758c0c24eccdcdf2ea8f813d37d83c7f483d9 ;;
"Darwin arm64") file=macos-arm64.tar.gz sum=092cfc0b1a1b47b59e237d0ccf419a0c39ccc57e2f88b348fea947490574fac7 ;;
MINGW*" x86_64") file=windows-x86_64.zip sum=4ccd1918b849cb54553112a2b00e8241a4e9b2b5f195dd6adef20937a86e1ab2 ;;
*) echo "no Blood toolchain for $(uname -sm)" >&2; exit 1 ;;
esac
dir=${RUNNER_TEMP:?}/blood
if command -v cygpath >/dev/null; then dir=$(cygpath "$dir"); fi
mkdir -p "$dir"
cd "$dir"
curl -fsSL --retry 3 -o "$file" "https://github.com/anomalyco/blood/releases/download/v$version/blood-$version-$file"
if command -v sha256sum >/dev/null; then sums=sha256sum; else sums="shasum -a 256"; fi
echo "$sum  $file" | $sums -c -
case $file in
*.zip) 7z x -bso0 "$file" && cygpath -w "$dir/bin" >> "$GITHUB_PATH" ;;
*) tar -xzf "$file" && echo "$dir" >> "$GITHUB_PATH" ;;
esac
