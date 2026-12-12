#!/usr/bin/env bash
# Install the MESA SDK and MESA, build the standard `star` executable, and
# assemble a slim runtime tree containing only what a worker needs.
#
# The node image build runs this script, and it also works unchanged on any
# x86-64 Linux account (an HPC login node, a workstation) to set up a worker
# without Docker.
#
# Archives are taken from $DIST_DIR when present, otherwise downloaded from
# the official Zenodo records. Everything is written under $PREFIX:
#
#   $PREFIX/mesasdk-<v>/    the MESA SDK (compiler toolchain)
#   $PREFIX/mesa-<v>/       the full MESA source and build
#   $PREFIX/work/star       the standard star executable
#   $PREFIX/runtime/        slim tree: bin/star, lib/, mesa/{data,star/defaults}
#
# Settings (environment variables):
#   MESA_VERSION, MESASDK_VERSION   releases to install
#   PREFIX        install location            (default /opt/mesa)
#   DIST_DIR      directory with archives     (default /dist)
#   BUILD_JOBS    parallel compile jobs       (default: all cores)
#   MESA_SKIP_TESTS=1   skip MESA's per-module self tests during ./install
#   MESA_SMOKE_TEST=0   skip the short model run that checks the runtime tree
#   MESA_URL, MESA_MD5, MESASDK_URL, MESASDK_MD5   override the download source

set -euo pipefail

MESA_VERSION=${MESA_VERSION:-26.04.1}
# The SDK's own init script sets MESASDK_VERSION, so keep ours under another name.
SDK_VERSION=${MESASDK_VERSION:-26.6.1}
PREFIX=${PREFIX:-/opt/mesa}
DIST_DIR=${DIST_DIR:-/dist}
BUILD_JOBS=${BUILD_JOBS:-$(nproc)}
MESA_SKIP_TESTS=${MESA_SKIP_TESTS:-0}
MESA_SMOKE_TEST=${MESA_SMOKE_TEST:-1}

say() { printf '\n==> %s\n' "$*"; }
die() { printf 'install_mesa.sh: %s\n' "$*" >&2; exit 1; }

# Download locations and checksums of the releases this project is tested with.
case "$MESA_VERSION" in
    26.04.1)
        : "${MESA_URL:=https://zenodo.org/records/19722306/files/mesa-26.04.1.zip?download=1}"
        : "${MESA_MD5:=994fd28f38da92efc80e38ca11d8317b}" ;;
esac
case "$SDK_VERSION" in
    26.6.1)
        : "${MESASDK_URL:=https://zenodo.org/records/20598423/files/mesasdk-x86_64-linux-26.6.1.tar.gz?download=1}"
        : "${MESASDK_MD5:=c5ef95aafe07848988959fd45cfe8baf}" ;;
esac

[ "$(id -u)" -ne 0 ] || die "MESA refuses to build as root; run this as an ordinary user"
[ "$(uname -m)" = x86_64 ] || die "the MESA SDK for Linux is x86-64 only (this is $(uname -m))"
for tool in tar unzip make perl md5sum python3; do
    command -v "$tool" >/dev/null || die "required tool '$tool' is not installed"
done

mkdir -p "$PREFIX"
PREFIX=$(cd "$PREFIX" && pwd)
case "$PREFIX" in *" "*) die "PREFIX must not contain spaces (MESA requirement)" ;; esac
DOWNLOADS="$PREFIX/.downloads"

# fetch NAME URL MD5 -> prints the path of a verified archive
fetch() {
    local name=$1 url=$2 md5=$3 path
    if [ -f "$DIST_DIR/$name" ]; then
        path="$DIST_DIR/$name"
        echo "using local $path" >&2
    else
        [ -n "$url" ] || die "$name not found in $DIST_DIR and no download URL is known; set the *_URL variable"
        command -v curl >/dev/null || die "curl is needed to download $name"
        mkdir -p "$DOWNLOADS"
        path="$DOWNLOADS/$name"
        echo "downloading $url" >&2
        curl --fail --location --retry 3 --silent --show-error --output "$path" "$url"
    fi
    if [ -n "$md5" ]; then
        echo "$md5  $path" | md5sum --check --status || die "$path does not match md5 $md5"
        echo "checksum ok: $name" >&2
    else
        echo "warning: no checksum known for $name; not verified" >&2
    fi
    printf '%s\n' "$path"
}

export MESASDK_ROOT="$PREFIX/mesasdk-$SDK_VERSION"
export MESA_DIR="$PREFIX/mesa-$MESA_VERSION"

if [ ! -x "$MESASDK_ROOT/bin/gfortran" ]; then
    say "Installing MESA SDK $SDK_VERSION"
    archive=$(fetch "mesasdk-x86_64-linux-$SDK_VERSION.tar.gz" "${MESASDK_URL:-}" "${MESASDK_MD5:-}")
    tar -xzf "$archive" -C "$PREFIX"
    [ -x "$MESASDK_ROOT/bin/gfortran" ] || die "SDK archive did not unpack to $MESASDK_ROOT"
fi

if [ ! -f "$MESA_DIR/install" ]; then
    say "Unpacking MESA $MESA_VERSION"
    archive=$(fetch "mesa-$MESA_VERSION.zip" "${MESA_URL:-}" "${MESA_MD5:-}")
    unzip -q "$archive" -d "$PREFIX"
    [ -f "$MESA_DIR/install" ] || die "MESA archive did not unpack to $MESA_DIR"
fi
rm -rf "$DOWNLOADS"

# The SDK init script reads unset variables, so relax `set -u` around it.
set +u
# shellcheck disable=SC1091
source "$MESASDK_ROOT/bin/mesasdk_init.sh"
set -u
export NPROCS="$BUILD_JOBS"
export OMP_NUM_THREADS="$BUILD_JOBS"

if [ ! -f "$MESA_DIR/lib/libstar.a" ]; then
    say "Building MESA with $BUILD_JOBS jobs (this takes a while)"
    cd "$MESA_DIR"
    if [ "$MESA_SKIP_TESTS" = 1 ]; then touch skip_test; fi
    if ! ./install; then
        tail -n 60 build.log >&2 || true
        die "MESA build failed; the end of build.log is above"
    fi
    grep -q "MESA installation was successful" build.log \
        || { tail -n 60 build.log >&2; die "MESA build did not report success"; }
fi

say "Building the star executable"
rm -rf "$PREFIX/work"
cp -r "$MESA_DIR/star/work" "$PREFIX/work"
(cd "$PREFIX/work" && ./mk >mk.log 2>&1) || { tail -n 40 "$PREFIX/work/mk.log" >&2; die "could not build star"; }
[ -x "$PREFIX/work/star" ] || die "star executable was not produced"

say "Assembling the runtime tree"
RUNTIME="$PREFIX/runtime"
rm -rf "$RUNTIME"
mkdir -p "$RUNTIME/bin" "$RUNTIME/lib" "$RUNTIME/mesa/star"
cp "$PREFIX/work/star" "$RUNTIME/bin/star"
# Shared libraries the executable takes from the SDK; system libraries
# (libc, libm, libz, libX11) come from the runtime image's own packages.
ldd "$PREFIX/work/star" | awk '$3 ~ /^\// {print $3}' | while read -r lib; do
    case "$(readlink -f "$lib")" in
        "$MESASDK_ROOT"/*) cp -L "$lib" "$RUNTIME/lib/" ;;
    esac
done
# Hard-link the data tables where possible: they are several GB.
cp -al "$MESA_DIR/data" "$RUNTIME/mesa/data" 2>/dev/null || cp -a "$MESA_DIR/data" "$RUNTIME/mesa/data"
cp -a "$MESA_DIR/star/defaults" "$RUNTIME/mesa/star/defaults"
printf 'MESA_VERSION=%s\nMESASDK_VERSION=%s\n' "$MESA_VERSION" "$SDK_VERSION" >"$RUNTIME/VERSION"

if [ "$MESA_SMOKE_TEST" = 1 ]; then
    say "Smoke test: a few timesteps using only the runtime tree"
    smoke=$(mktemp -d "$PREFIX/.smoke.XXXXXX")
    cat >"$smoke/inlist" <<'EOF'
&star_job
   create_pre_main_sequence_model = .true.
   pgstar_flag = .false.
/
&eos
/
&kap
   Zbase = 0.02d0
/
&controls
   initial_mass = 1.0d0
   initial_z = 0.02d0
   max_model_number = 3
   photo_interval = -1
/
&pgstar
/
EOF
    # Run with a clean environment and with the SDK and the full MESA tree
    # moved aside, so the test only passes if the runtime tree is complete.
    # (The executable's RPATH names the SDK, which would otherwise be found.)
    aside="$PREFIX/.aside"
    mkdir "$aside"
    mv "$MESASDK_ROOT" "$MESA_DIR" "$aside/"
    restore() { mv "$aside/$(basename "$MESASDK_ROOT")" "$aside/$(basename "$MESA_DIR")" "$PREFIX/" && rmdir "$aside"; }
    trap restore EXIT
    status=0
    (cd "$smoke" && env -i PATH=/usr/bin:/bin HOME="$smoke" \
        MESA_DIR="$RUNTIME/mesa" MESA_CACHES_DIR="$smoke/caches" \
        LD_LIBRARY_PATH="$RUNTIME/lib" OMP_NUM_THREADS="$BUILD_JOBS" \
        "$RUNTIME/bin/star" >star.log 2>&1) || status=$?
    restore
    trap - EXIT
    if [ "$status" -ne 0 ] || ! grep -q "termination code: max_model_number" "$smoke/star.log"; then
        tail -n 40 "$smoke/star.log" >&2
        die "smoke test failed (exit $status); output above, kept in $smoke"
    fi
    rm -rf "$smoke"
    echo "smoke test passed"
fi

say "Done"
du -sh "$RUNTIME" | awk '{print "runtime tree: " $1 " at " $2}'
