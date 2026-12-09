# syntax=docker/dockerfile:1.20
ARG BASE_IMAGE=ubuntu:26.04
ARG PYTHON_VERSION=3.14

FROM $BASE_IMAGE AS build

ARG DEBIAN_FRONTEND=noninteractive
ARG BUILD_RUST_STUB=true
ARG RUST_VERSION=1.89
ARG PYTHON_VERSION

RUN <<"EOF"
echo "http://ftp.uni-stuttgart.de/ubuntu/
http://ftp.acc.umu.se/ubuntu/" >> /etc/apt/mirrors.txt
cp /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.mirrors.sources
sed -i 's;http://\(archive\|security\).ubuntu.com/ubuntu/;mirror+file:///etc/apt/mirrors.txt;' /etc/apt/sources.list.d/ubuntu.mirrors.sources
echo 'Acquire::http::Timeout "10";
Acquire::ftp::Timeout "10";' >> /etc/apt/apt.conf.d/99timeout
EOF

WORKDIR /root/build/boltstub
RUN --mount=from=boltstub,target=/tmp/boltstub <<EOF
set -e
if [ "$BUILD_RUST_STUB" = "true" ]; then
    apt-get update
    apt-get install -y python$PYTHON_VERSION python$PYTHON_VERSION-dev gcc curl
    rm -rf /var/lib/apt/lists/*
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain=$RUST_VERSION --profile=minimal
    . "$HOME/.cargo/env"
    rustup set auto-install disable
    cp -r /tmp/boltstub/* .
    PYO3_PYTHON=python$PYTHON_VERSION cargo build --release
    cp target/release/boltstub /root/build/boltstub-bin
else
    touch /root/build/boltstub-bin
    chmod +x /root/build/boltstub-bin
fi
EOF

FROM $BASE_IMAGE

ARG DEBIAN_FRONTEND
ARG PYTHON_VERSION

COPY --from=build --parents /etc/apt/mirrors.txt /etc/apt/sources.list.d/ubuntu.mirrors.sources /etc/apt/apt.conf.d/99timeout /
RUN apt-get update && \
    apt-get install -y \
    git \
    tzdata \
    python$PYTHON_VERSION \
    libpython$PYTHON_VERSION \
    python3-pip \
    python3-venv \
    golang \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /root/build/boltstub-bin /usr/local/bin/boltstub
ENV PYTHON=python3
