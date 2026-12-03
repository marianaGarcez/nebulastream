# syntax=docker/dockerfile:1
# Adds the MEOS library (and its geospatial dependencies) on top of the standard
# nes-development image, so the MEOS plugin (nes-plugins/MEOS) can be built.
#
# This is an OPTIONAL layer inserted between Development.dockerfile (:default) and
# DevelopmentLocal.dockerfile by `install-local-docker-environment.sh --meos`.
# It intentionally builds FROM the full development image so it inherits the whole
# toolchain (clang, rust, docker CLI, iree, ...) and only adds what MEOS needs.
#
# libmeos is built from the MobilityDB repository (not the standalone MEOS repository) with every
# family (-DMEOS=ON -DALL=ON), the same way MobilityNebula's CI and MEOS-API's provision-meos.sh build
# it. The MEOS code generator (item 7) derives its catalog from the same MobilityDB commit, so the
# headers installed here and the generated plugin always describe the same MEOS.
ARG TAG=latest
FROM nebulastream/nes-development:${TAG}

USER root

# MEOS build/runtime dependencies: GEOS, PROJ, json-c always; GSL; GDAL for the raster family.
# H3 is built below from the release the MobilityDB checkout names (install-h3.sh), as provision-meos does.
RUN apt-get update -y && apt-get install -y \
        libgeos-dev \
        libproj-dev \
        libgsl-dev \
        libjson-c-dev \
        libgdal-dev \
        autoconf \
        automake \
        libtool \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Build and install libmeos into /usr/local, where cmake/Findmeos.cmake looks (meos.h + libmeos.so).
# MEOS_COMMIT must equal nes-plugins/MEOS/MEOS_COMMIT (the pin the MEOS code generator checks against).
ARG MEOS_REPO=https://github.com/MobilityDB/MobilityDB.git
ARG MEOS_COMMIT=a4628bfc7d9456c2f09fcc7e9222494d39441795
RUN set -eux; \
    mkdir /tmp/meos-src; \
    cd /tmp/meos-src; \
    git init -q; \
    git fetch -q --depth 1 "${MEOS_REPO}" "${MEOS_COMMIT}"; \
    git checkout -q FETCH_HEAD; \
    H3_ARGS=""; \
    if [ -f .github/scripts/install-h3.sh ]; then \
        bash .github/scripts/install-h3.sh /usr/local; \
        H3_ARGS="-DH3_LIBRARY=/usr/local/lib/libh3.so -DH3_INCLUDE_DIR=/usr/local/include/h3"; \
    fi; \
    cmake -S . -B build -G Ninja -DMEOS=ON -DALL=ON -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local ${H3_ARGS}; \
    cmake --build build -j"$(nproc)"; \
    cmake --install build; \
    ldconfig; \
    rm -rf /tmp/meos-src
