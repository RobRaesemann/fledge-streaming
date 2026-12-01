# Runtime image for the Docker constrained storage ingest benchmark
# (run_docker_matrix.sh). Nothing is built in the image: the benchmark
# executable, the Fledge libraries and the storage plugins are the ones built
# on the host (Debian 13, like this image) and are bind mounted read only at
# their host path, so the container measures exactly the binaries the host
# reference measures. The image only carries the shared libraries those
# binaries need according to ldd, and coreutils' timeout.
FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      libstdc++6 libgcc-s1 zlib1g libexpat1 libzstd1 \
      libssl3t64 libcurl4t64 libpython3.13 \
 && rm -rf /var/lib/apt/lists/*
# The sqlite3 command line tool (database creation and the row count) is bind
# mounted from the host as well, see run_docker_matrix.sh.
