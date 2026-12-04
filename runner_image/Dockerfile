FROM ubuntu:26.04

ARG DEBIAN_FRONTEND=noninteractive

RUN <<"EOF"
echo "http://ftp.uni-stuttgart.de/ubuntu/
http://ftp.acc.umu.se/ubuntu/" >> /etc/apt/mirrors.txt
cp /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.mirrors.sources
sed -i 's;http://\(archive\|security\).ubuntu.com/ubuntu/;mirror+file:///etc/apt/mirrors.txt;' /etc/apt/sources.list.d/ubuntu.mirrors.sources
echo 'Acquire::http::Timeout "10";
Acquire::ftp::Timeout "10";' >> /etc/apt/apt.conf.d/99timeout
EOF
RUN apt-get update && \
    apt-get install -y \
        git \
        tzdata \
        python3 \
        python3-pip \
        python3-venv \
        golang \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHON=python3
