# Vergleichs-Image für einen entfernten Messhost (scripts/vergleich-entfernt.sh).
#
# Enthält das Repo eines Commits samt Git-Historie (für die A/B-Messung), die
# fünf Vergleichsumgebungen aus einrichten.sh und die Docker-CLI mit Compose,
# mit der der Lauf seine Dienste über den Socket des Hosts startet. Auf dem
# Host liegt nichts außer Image und Container.
#
# Python und uv wie der CI-Job unit-tests (.github/workflows/ci.yml); Docker-CLI wie der
# Daemon auf celsius.
#
# Basis-Images per Digest gepinnt (Scorecard Pinned-Dependencies); Dependabot
# hebt Tag und Digest gemeinsam an (.github/dependabot.yml).
FROM docker:29.10.2-cli@sha256:cc8dfc3346c62e18fef4a763004e6a4a09edbe23c2796b5a531bc416fea27439 AS docker

FROM ghcr.io/astral-sh/uv:0.14.0-python3.14-trixie@sha256:aacd0adc5a22550481e9f2d0d74bf221b55f4d6180c65a6f9fe137314ed130ba
COPY --from=docker /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose

ENV UV_LINK_MODE=copy UV_FROZEN=1
WORKDIR /repo
COPY . /repo
RUN benchmarks/comparison/einrichten.sh \
    && uv sync --no-default-groups --group messung

ENTRYPOINT ["benchmarks/comparison/im-container.sh"]
