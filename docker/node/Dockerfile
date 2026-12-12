# syntax=docker/dockerfile:1
#
# Stars@Home node: everything a volunteer runs, in one image.
#
#   stage "mesa"   installs the MESA SDK and compiles MESA
#   stage "build"  compiles the node (Rust)
#   stage "runtime" keeps the star executable, its libraries, MESA's data
#                  tables and the node binary. No compiler, no Python.
#
# Build from the repository root:
#
#   docker build -f docker/node/Dockerfile -t starsathome-node .
#
# The MESA and SDK archives (about 2.5 GB) are downloaded from Zenodo and
# checked against their published checksums. If you already have them, point
# the build at their directory to skip the download:
#
#   docker build -f docker/node/Dockerfile -t starsathome-node \
#       --build-context dist=/path/to/dir/with/archives .

ARG UBUNTU_VERSION=24.04

# Archives supplied with --build-context dist=DIR replace this empty stage.
FROM scratch AS dist

# ------------------------------------------------------------------- mesa
FROM docker.io/library/ubuntu:${UBUNTU_VERSION} AS mesa

ARG MESA_VERSION=26.04.1
ARG MESASDK_VERSION=26.6.1
ARG BUILD_JOBS=
ARG MESA_SKIP_TESTS=0

# Prerequisites listed by the MESA SDK for Debian/Ubuntu, plus tools the
# install script uses. python3 is needed only here: MESA's build runs a
# Python preprocessor (fypp) for some modules.
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        binutils make perl libx11-6 libx11-dev zlib1g zlib1g-dev tcsh libc6-dev \
        ca-certificates curl unzip xz-utils bzip2 file python3 \
 && rm -rf /var/lib/apt/lists/*

# MESA will not build as root.
RUN useradd --create-home --uid 10001 mesa && mkdir -p /opt/mesa && chown mesa:mesa /opt/mesa
USER 10001

COPY --chown=mesa:mesa docker/node/install_mesa.sh /opt/mesa/install_mesa.sh
RUN --mount=type=bind,from=dist,target=/dist \
    MESA_VERSION=${MESA_VERSION} MESASDK_VERSION=${MESASDK_VERSION} \
    MESA_SKIP_TESTS=${MESA_SKIP_TESTS} \
    BUILD_JOBS=${BUILD_JOBS:-$(nproc)} PREFIX=/opt/mesa DIST_DIR=/dist \
    /opt/mesa/install_mesa.sh

# ------------------------------------------------------------------ build
# Debian 12's C library is older than Ubuntu 24.04's, so the binary runs there.
FROM docker.io/library/rust:1-slim-bookworm AS build

# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc libc6-dev make cmake \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY node/Cargo.toml node/Cargo.lock ./
COPY node/src ./src
COPY node/catalog ./catalog
RUN cargo build --release --locked

# ---------------------------------------------------------------- runtime
FROM docker.io/library/ubuntu:${UBUNTU_VERSION} AS runtime

# libx11 and zlib are the system libraries star links against.
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends libx11-6 zlib1g ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --uid 10001 mesa \
 && mkdir -p /var/lib/starsathome/caches /srv/starsathome \
 && chown -R mesa:mesa /var/lib/starsathome /srv/starsathome

COPY --from=mesa /opt/mesa/runtime /opt/mesa
COPY --from=build /src/target/release/starsathome-node /usr/local/bin/starsathome-node

ENV MESA_DIR=/opt/mesa/mesa \
    LD_LIBRARY_PATH=/opt/mesa/lib \
    STARSATHOME_STAR_EXE=/opt/mesa/bin/star \
    STARSATHOME_DATA_DIR=/var/lib/starsathome

USER 10001

# Fail the build unless this image can really run MESA: the node runs its
# reference model exactly as it will before taking work. The digest printed
# here is the value a network can pin as `selftest_out`.
RUN starsathome-node selftest --data-dir /tmp/selftest && rm -rf /tmp/selftest

# The node's keys, its copy of the ledger, the results it keeps for the
# network and MESA's caches (several GB, built on first use) live here;
# mount a volume to keep them. Several nodes on one machine can share the
# caches by mounting one volume at /var/lib/starsathome/caches.
VOLUME /var/lib/starsathome
# Nodes find each other by hole punching and need no published port.
# Publishing this one (-p 7878:7878/udp) only helps direct connections on
# networks where hole punching fails.
EXPOSE 7878/udp

# `docker stop` sends SIGTERM: the node hands its models back to the queue.
STOPSIGNAL SIGTERM
ENTRYPOINT ["starsathome-node"]
CMD ["run"]
