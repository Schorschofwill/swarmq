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
FROM docker:29.10.0-cli@sha256:34507eb5069d8be82c95dd3b6987d4250fd5fee49b82e2509b7d7a7030740d6d AS docker

FROM ghcr.io/astral-sh/uv:0.13.12-python3.14-trixie@sha256:61c1a15d36bec9c753414dd3db6f4953b2ea6cd50d0787d34581840756cb79df
COPY --from=docker /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose

ENV UV_LINK_MODE=copy UV_FROZEN=1
WORKDIR /repo
COPY . /repo
RUN benchmarks/comparison/einrichten.sh \
    && uv sync --no-default-groups --group messung

ENTRYPOINT ["benchmarks/comparison/im-container.sh"]
