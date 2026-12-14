# qits-platform-orchestrator as a GraalVM-native container IMAGE — the same shape as every other qits
# service's docker/Dockerfile: a Mandrel builder stage compiles the binary, a minimal runtime stage
# carries only it.
#
# This file is not how the binary is built; it is how the binary is SHIPPED. `.sdkmanrc` names
# 25.0.2-graalce, so `sdk env && ./mvnw package -Dnative` produces service/target/qits-platform-orchestrator
# locally with no container involved. What this adds is the image around it — and a way for a machine
# with no GraalVM to get a binary at all, since the builder stage brings its own native-image.
#
# Build from the repo root:
#
#     docker build -t qits/qits-platform-orchestrator:latest -f docker/Dockerfile .
#
# --- `docker run` with no configuration FAILS, and that is the honest behaviour -------------------
# The `orchestrator` jar's datasource is an EXPRESSION over the platform's generic resource contract
# — `jdbc.url=${QITS_RESOURCE_DB_URL}` and its username/password siblings — with no fallback url at
# all. Unset, the expressions are unresolvable and the process dies during Flyway's first connect
# naming the missing variable.
#
# That is a missing-configuration failure, not a packaging one, and it is deliberately NOT patched
# here with an `ENV`: no address this image could name would be right on a real platform, and a
# default would only make the bare run "work" against a store nobody meant. It matters more here than
# in most services — this database is the only account of what a run deleted — so opening the
# wrong one silently would be the worst failure this image could have. What a deployment supplies
# instead is the triple:
#
#     QITS_RESOURCE_DB_URL=jdbc:postgresql://<tier>-qits-oci-postgresql:5432/qits_platform_orchestrator
#     QITS_RESOURCE_DB_USERNAME=qits_platform_orchestrator
#     QITS_RESOURCE_DB_PASSWORD=…
#
# and nobody types those: `.config/qits/deployments.yml` declares `resources: postgresql:db`, and
# qits-platform-deployments creates the role and the database before this container starts and
# injects all three. This image carries no volume for data — the store is another container's.
#
# --- stage `build`: native-compile ----------------------------------------------------------------
# The builder JDK MUST be 25: native-image cannot read bytecode newer than its own JDK, and this
# project targets release 25.
#
# QITS_DOMAIN is the platform's public domain; release recipes pass --opt build-arg:QITS_DOMAIN.
# Global (declared before any FROM) so every FROM below can read it.
ARG QITS_DOMAIN=wohlben.eu

# `mirror.qits.${QITS_DOMAIN}/quay/…` is qits-mirror's pull-through mirror of quay.io: the
# first build fetches the image from upstream and caches it, every later build is served from local
# disk. The tag is upstream's, unchanged — the mirror revalidates it, so `jdk-25` still moves when
# quay moves it.
FROM mirror.qits.${QITS_DOMAIN}/quay/quarkus/ubi9-quarkus-mandrel-builder-image:jdk-25 AS build
USER root
WORKDIR /src

# Fetch the Maven distribution first, keyed only on the wrapper files, so a source-only change does
# not re-download it.
COPY mvnw .
COPY .mvn/ .mvn/
RUN ./mvnw --version

# The whole reactor, not a module list. `-am` builds service's dependency from source —
# `qits-platform-orchestrator-domain` is a version this repo never publishes, so a builder container with an
# empty ~/.m2 has nowhere else to get it. Copying module by module would mean editing this file every
# time one is added, and forgetting to would fail the build with an unresolved dependency rather than
# anything that names the real cause. `.dockerignore` is what keeps this cheap.
COPY . .

# --- where the three qits jars come from ----------------------------------------------------------
# This repo depends on qits-db-core (PatientPgDriver, DbRetry), qits-auth-core (the forward-auth
# mechanism and the machine gate) and qits-arch-rules, which live only on the platform's own Maven
# repository. Both platform hosts are code plus one input, the public domain:
#
#   https://registry.qits.$QITS_DOMAIN/artifacts/maven/maven   hosted Maven (qits-artifacts)
#   https://mirror.qits.$QITS_DOMAIN/mirror/maven/central      Maven Central cache (qits-mirror)
#
# The RUN below derives both and exports them for that RUN alone; `.qits-maven-settings.xml` reads
# them as ${env.…}, mirroring the `qits-maven` repository id onto the first and Central onto the
# second. The CI recipe passes QITS_DOMAIN; the default is the live platform's.
ARG QITS_DOMAIN=wohlben.eu
ARG QITS_MAVEN_REPOSITORY_URL
ARG QITS_MAVEN_CENTRAL_URL

# --- and how Maven authenticates ------------------------------------------------------------------
# Both hosts answer 401 anonymously, so every build that resolves through them needs a credential.
# The two secret mounts put the CI run's commissioned client into THIS `RUN`'s environment and
# nowhere else — not a layer, not the image history. That is why they are not build args: this image
# is pullable, and a build arg is recorded where anyone who pulls it can read it.
# `.qits-maven-settings.xml` reads the two variables as the `qits-maven-network` server.
# The `RUN` reads the two mounted files itself: docker 26's BuildKit has no `env=` mount option.
# FILE form (`/run/secrets/<id>`, read into the command's own environment), not the `env=` mount
# form: env= needs a dockerfile frontend the builder chooses, while the bare file mount is served
# identically by every frontend version — and under the platform builder the frontend is the
# builder's, not this file's, to pick. Absent secrets leave both variables empty (`|| true` is every
# hand build's state), so a hand build without them still starts and fails at the first 401 with
# Maven naming the host. Pass your own client to build by hand: `--secret id=qits-client-id,env=…
# --secret id=qits-client-secret,env=…`.
#
# -Dnative flips quarkus.native.enabled (service/pom.xml carries its own `native` profile). Cap
# native-image RAM so the build is deterministic on small machines.
#
# -DskipTests skips execution, not compilation: test sources still compile here. Running them is what
# is not possible in this stage — the suite spawns an embedded postgres, and PackagedSurfaceIT (which
# the `native` profile un-skips) launches the binary against one. `./mvnw verify` on a clone is the
# gate for those.
#
# --- no Maven cache mount (qits-3027) -------------------------------------------------------------
# Maven resolves through the URLs the runner passes as build args: the node mirror (qits-3004),
# read-only over HTTP. There is no shared cache mount, so no build can write what another reads.
RUN --mount=type=secret,id=qits-client-id \
    --mount=type=secret,id=qits-client-secret \
    export QITS_MAVEN_AUTH_USR="$(cat /run/secrets/qits-client-id 2>/dev/null || true)"; \
    export QITS_MAVEN_AUTH_PSW="$(cat /run/secrets/qits-client-secret 2>/dev/null || true)"; \
    export QITS_MAVEN_REPOSITORY_URL="${QITS_MAVEN_REPOSITORY_URL:-https://registry.qits.$QITS_DOMAIN/artifacts/maven/maven}"; \
    export QITS_MAVEN_CENTRAL_URL="${QITS_MAVEN_CENTRAL_URL:-https://mirror.qits.$QITS_DOMAIN/mirror/maven/central}"; \
    for url in "$QITS_MAVEN_REPOSITORY_URL" "$QITS_MAVEN_CENTRAL_URL"; do \
      host=; \
      case "$url" in https://*) host=${url#https://}; host=${host%%/*}; host=${host%:[0-9]*} ;; esac; \
      case "$host" in \
        *[!A-Za-z0-9.-]* | "") QITS_MAVEN_AUTH_USR=; QITS_MAVEN_AUTH_PSW= ;; \
        *.qits."$QITS_DOMAIN") ;; \
        *) QITS_MAVEN_AUTH_USR=; QITS_MAVEN_AUTH_PSW= ;; \
      esac; \
    done; \
    ./mvnw -B -ntp -s .qits-maven-settings.xml -pl service -am package -Dnative -DskipTests \
      -Dqits.maven.repository.url="$QITS_MAVEN_REPOSITORY_URL" \
      -Dquarkus.native.native-image-xmx=4g \
      org.cyclonedx:cyclonedx-maven-plugin:2.9.1:makeBom \
      -DoutputFormat=json -DoutputName=sbom -DschemaVersion=1.6 \
      -Dcyclonedx.skipNotDeployed=false
# makeBom RIDES ON THE INVOCATION ABOVE rather than getting a second one, for the same reason
# everything else in this RUN is one instruction: a second `./mvnw` would be a second layer over a
# native compile, and a re-resolve of the same reactor to produce a document the first run already
# had the model for.
#
# cyclonedx.skipNotDeployed=false is LOAD-BEARING, measured in qits-artifacts-service on its first
# release: `service` is <packaging>quarkus</packaging> and ships as this image rather than as a jar,
# so it skips maven-deploy — and the plugin SKIPS deploy-skipping modules by default, with a green
# build and one INFO line. The sbom stage's COPY then fails on a file nothing wrote. The spelling
# matters too: a bare -DskipNotDeployed=false is silently ignored, and only the cyclonedx.-prefixed
# property reaches the plugin.

# --- sbom -----------------------------------------------------------------------------------------
# The service module's CycloneDX document, exported so the release step can PUT it to the platform's
# SBOM store. A stage rather than a layer of the runtime image, and BEFORE the runtime stage on
# purpose: the last stage is what a plain `docker build` builds, and that must stay the image.
# `.config/qits/ci-event-release.yml` reaches this one with `--opt target=sbom --output type=local`
# using the SAME args and secrets as the image build, so every layer above is a cache hit and the
# export costs seconds rather than a second native compile.
FROM scratch AS sbom
COPY --from=build /src/service/target/sbom.json /sbom.json

# --- runtime --------------------------------------------------------------------------------------
# `mirror.qits.${QITS_DOMAIN}/redhat/…` is the same mirror, pointed at registry.access.redhat.com.
FROM mirror.qits.${QITS_DOMAIN}/redhat/ubi9/ubi-minimal:9.6
WORKDIR /work

# Nothing is installed here. This service shells out to nothing at all — the binary and libc are the
# whole runtime. If that ever stops being true, the missing executable will surface as an IOException
# at the first request rather than at build time, so add the package in the same commit as the code
# that forks it.

# `quarkus.package.output-name` names the binary `qits-platform-orchestrator` (no -runner suffix), so the
# process is identifiable in `ps`/`docker top`. It is built by `service`, the one module of the two
# that is an application; `orchestrator` is a library jar with nothing to native-compile.
COPY --from=build --chown=1001:root /src/service/target/qits-platform-orchestrator /work/qits-platform-orchestrator
RUN chmod +x /work/qits-platform-orchestrator

# NO MOUNT POINT FOR DATA. The store is another container's: this service writes nothing to disk that
# outlives it, so there is no volume to own and none to back up. The durability this component exists
# to provide is the postgres one.

# 8080: plain HTTP, where the edge proxies and the deployer probes health. 443: TLS with the
# platform certificate, once the deployer hands it over (tls: wildcard, qits-3260). uid 1001 may
# bind 443: Docker sets net.ipv4.ip_unprivileged_port_start=0 in the container.
EXPOSE 8080 443
USER 1001

# Everything this service serves hangs off /orchestrator — the API at /orchestrator/api/* and health, openapi and swagger-ui at /orchestrator/q/* — because qits-gateway
# routes verbatim by prefix. The paths are in application.properties, not here; see README.md.
ENTRYPOINT ["/work/qits-platform-orchestrator", "-Dquarkus.http.host=0.0.0.0"]
