# Минимальный образ из уже собранного бинаря. Rust внутри не собирается.
#
#   bash release/make-release.sh
#   docker build -f release/Dockerfile -t typeql-sync:0.3.0 release/dist
#
# База обязана нести glibc не ниже версии из release/dist/MANIFEST.txt.
# Шаг RUN ниже проверяет это сразу, а не в пилоте.
ARG BASE_IMAGE=debian:trixie-slim
FROM ${BASE_IMAGE}

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates; \
    rm -rf /var/lib/apt/lists/*; \
    useradd --system --create-home --uid 10001 --shell /usr/sbin/nologin typeql

COPY --chown=root:root --chmod=0755 typeql-sync-linux-x86_64 /usr/local/bin/typeql-sync

RUN /usr/local/bin/typeql-sync --help > /dev/null

USER 10001:10001
WORKDIR /home/typeql
ENTRYPOINT ["/usr/local/bin/typeql-sync"]
CMD ["--help"]
