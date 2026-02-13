# Lattice Kafka Server — runtime image
#
# The binary is pre-built locally (requires OCaml 5.2.0+ox switch for unboxed types).
# Build it first:
#   opam exec --switch 5.2.0+ox -- dune build bin/lattice_kafka_server.exe
#
# Then build this image from the repo root:
#   docker build -f deploy/lattice/Dockerfile -t lattice-kafka .

FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    librocksdb8.9 zlib1g libsnappy1v5 liblz4-1 libzstd1 \
    libbz2-1.0 libgflags2.2 && \
    rm -rf /var/lib/apt/lists/*

COPY _build/default/bin/lattice_kafka_server.exe /usr/local/bin/lattice-kafka
COPY deploy/lattice/entrypoint.sh /usr/local/bin/entrypoint.sh

EXPOSE 9092 7000
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
