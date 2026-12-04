# syntax=docker/dockerfile:1.20
FROM ubuntu:26.04 AS build

ARG DEBIAN_FRONTEND=noninteractive
ARG BUILD_RUST_STUB=true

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
    apt-get install -y python3 python3-dev gcc curl
    rm -rf /var/lib/apt/lists/*
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain=1.89.0
    export PATH="/root/.cargo/bin:$PATH"
    cp -r /tmp/boltstub/* .
    cargo build --release
    cp target/release/boltstub /root/build/boltstub-bin
else
    touch /root/build/boltstub-bin
    chmod +x /root/build/boltstub-bin
fi
EOF

FROM ubuntu:26.04

ARG DEBIAN_FRONTEND=noninteractive
COPY --from=build --parents /etc/apt/mirrors.txt /etc/apt/sources.list.d/ubuntu.mirrors.sources /etc/apt/apt.conf.d/99timeout /
RUN apt-get update && \
    apt-get install -y \
    git \
    tzdata \
    python3 \
    python3-pip \
    python3-venv \
    golang \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /root/build/boltstub-bin /usr/local/bin/boltstub
ENV PYTHON=python3
