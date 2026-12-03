FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN <<"EOF"
echo "http://ftp.uni-stuttgart.de/ubuntu/
http://ftp.acc.umu.se/ubuntu/" >> /etc/apt/mirrors.txt
cp /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.mirrors.sources
sed -i 's;http://\(archive\|security\).ubuntu.com/ubuntu/;mirror+file:///etc/apt/mirrors.txt;' /etc/apt/sources.list.d/ubuntu.mirrors.sources
echo 'Acquire::http::Timeout "10";
Acquire::ftp::Timeout "10";' >> /etc/apt/apt.conf.d/99timeout
EOF
RUN apt-get update && \
    apt-get install -y locales && \
    apt-get clean && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/* && \
    localedef -i en_US -c -f UTF-8 -A /usr/share/locale/locale.alias en_US.UTF-8 \
 && rm -rf /var/lib/apt/lists/*
ENV LANG=en_US.UTF-8

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        python3-full \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

COPY . /waiter
WORKDIR /waiter

CMD ["python3", "/waiter/bootstrap.py"]
