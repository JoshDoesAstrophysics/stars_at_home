# syntax=docker/dockerfile:1
# Stars@Home node image. Build from the repo root: docker build -f docker/node/Dockerfile -t starsathome-node [--build-context dist=DIR_WITH_MESA_ARCHIVES] .

ARG UBUNTU_VERSION=24.04

# empty stage; --build-context dist=DIR replaces it
FROM scratch AS dist

FROM docker.io/library/ubuntu:${UBUNTU_VERSION} AS mesa

ARG MESA_VERSION=26.04.1
ARG MESASDK_VERSION=26.6.1
ARG BUILD_JOBS=
ARG MESA_SKIP_TESTS=0

# python3 is needed only here, for MESA's fypp preprocessor
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        binutils make perl libx11-6 libx11-dev zlib1g zlib1g-dev tcsh libc6-dev ca-certificates curl unzip xz-utils bzip2 file python3 \
 && rm -rf /var/lib/apt/lists/*

# MESA will not build as root.
RUN useradd --create-home --uid 10001 mesa && mkdir -p /opt/mesa && chown mesa:mesa /opt/mesa
USER 10001

COPY --chown=mesa:mesa docker/node/install_mesa.sh /opt/mesa/install_mesa.sh
RUN --mount=type=bind,from=dist,target=/dist \
    MESA_VERSION=${MESA_VERSION} MESASDK_VERSION=${MESASDK_VERSION} MESA_SKIP_TESTS=${MESA_SKIP_TESTS} BUILD_JOBS=${BUILD_JOBS:-$(nproc)} PREFIX=/opt/mesa DIST_DIR=/dist /opt/mesa/install_mesa.sh

# Debian 12's older libc, so the binary also runs on Ubuntu 24.04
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

FROM docker.io/library/ubuntu:${UBUNTU_VERSION} AS runtime

# the system libraries star links against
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

# fails the build if MESA cannot run here; prints the digest a network can pin as selftest_out
RUN starsathome-node selftest --data-dir /tmp/selftest && rm -rf /tmp/selftest

# keys, ledger, stored results and MESA's caches; nodes on one machine can share the caches with a volume at /var/lib/starsathome/caches
VOLUME /var/lib/starsathome
# optional: hole punching needs no published port
EXPOSE 7878/udp

# SIGTERM makes the node hand its models back to the queue
STOPSIGNAL SIGTERM
ENTRYPOINT ["starsathome-node"]
CMD ["run"]
