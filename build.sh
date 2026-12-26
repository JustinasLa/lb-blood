#!/bin/sh
# Builds lb with the git commit in it, so `lb --version`, `lb doctor` and the
# daemon's /health can tell two builds of the same version apart.
#
#   ./build.sh [-o OUT] [blood build flags, such as --target TRIPLE]
#
# It compiles a copy in target/src, so the working tree stays as it is.
# LB_BUILD=... in the environment sets the build by hand.
set -eu
cd "$(dirname "$0")"
out=lb
if [ "${1:-}" = -o ]; then out=$2; shift 2; fi
if [ -z "${LB_BUILD+x}" ]; then
    LB_BUILD=$(git rev-parse --short=7 HEAD 2>/dev/null || true)
    if [ -n "$LB_BUILD" ] && [ -n "$(git --no-optional-locks status --porcelain --untracked-files=no)" ]; then
        LB_BUILD=$LB_BUILD-dirty
    fi
fi
case $LB_BUILD in *[!A-Za-z0-9._-]*) echo "build.sh: LB_BUILD may hold only [A-Za-z0-9._-]" >&2; exit 1 ;; esac
rm -rf target/src
mkdir -p target/src
cp -R package.blood package.lock src target/src/
sed "s/BUILD_RAW: str = \"\"/BUILD_RAW: str = \"$LB_BUILD\"/" src/build_id.blood > target/src/src/build_id.blood
case $out in /*) ;; *) out=$PWD/$out ;; esac
cd target/src
exec blood build lb.main -o "$out" "$@"
