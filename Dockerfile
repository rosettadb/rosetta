# The CLI ships with its own Java runtime, which needs a glibc-based image (it cannot run on Alpine).
FROM debian:stable-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends tzdata curl unzip ca-certificates \
  && rm -rf /var/lib/apt/lists/*

RUN mkdir /opt/rosetta
COPY binary/build/image/binary-linux-x64 /opt/rosetta/
ENV PATH="/opt/rosetta/bin:${PATH}"
