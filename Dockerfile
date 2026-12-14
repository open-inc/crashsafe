# --- mongodb-tools build stage ------------------------------------------------
# Every prebuilt mongodump/mongorestore (Alpine's mongodb-tools 100.14.1-r3,
# upstream releases through 100.20.1) still embeds golang.org/x/net < 0.62.0
# (CVE-2026-78661, CVE-2026-97045) and golang.org/x/crypto with openpgp
# (GO-2026-5932), so scanners flag the image no matter which package we
# install. Build the two tools we actually ship from the latest release tag
# with those modules bumped to the fixed versions. Drop this stage and return
# to `apk add mongodb-tools` once a fixed package ships.
#
# Pin the patch release explicitly: a floating minor tag let an older
# toolchain get baked in, and older Go stdlibs are flagged for
# CVE-2026-39821 (net/http's vendored x/net/idna), CVE-2026-33818
# (encoding/asn1), CVE-2026-56859 (encoding/xml), CVE-2026-56853
# (net/http), CVE-2026-56862 (crypto/tls), CVE-2026-56857,
# CVE-2026-78663 et al., below 1.27.3 CVE-2026-111943 and, below 1.27.4,
# CVE-2026-97054. A 1.26+
# toolchain is also a hard requirement: x/crypto v0.56.0+ declares
# `go 1.26.0`, which a 1.25 toolchain refuses to build. Bump this when a
# newer patch release lands.
FROM golang:1.27.4-alpine AS mongo-tools
RUN apk add --no-cache git
# 100.20.1 already ships github.com/klauspost/compress v1.20.3, x/crypto
# v0.58.0, x/net v0.61.0 and x/text v0.43.0. 100.20.0 dropped support for
# MongoDB servers < 4.2.
ARG MONGO_TOOLS_VERSION=100.20.1
RUN git clone --depth 1 --branch ${MONGO_TOOLS_VERSION} https://github.com/mongodb/mongo-tools.git /src
WORKDIR /src
# The repo vendors its dependencies, so re-vendor after the bump.
# GO-2026-5932 (x/crypto/openpgp is unmaintained) is only fixed by the
# untagged x/crypto commit that moves openpgp into its own module, hence the
# pseudo-version; switch to the next tagged x/crypto release once it exists.
# mongo-tools doesn't import openpgp, and the packages it uses from x/net
# (http2, hpack, httpguts, idna) are unchanged in v0.62.0.
RUN go get golang.org/x/net@v0.62.0 \
        golang.org/x/crypto@v0.58.1-0.20261009181718-2f1f834330b2 \
    && go mod vendor
# -X main.VersionStr mirrors what upstream's release build injects, so
# `mongodump --version` stays meaningful.
RUN CGO_ENABLED=0 go build -trimpath \
        -ldflags="-s -w -X main.VersionStr=${MONGO_TOOLS_VERSION} -X main.GitCommit=${MONGO_TOOLS_VERSION}" \
        -o /out/mongodump ./mongodump/main \
    && CGO_ENABLED=0 go build -trimpath \
        -ldflags="-s -w -X main.VersionStr=${MONGO_TOOLS_VERSION} -X main.GitCommit=${MONGO_TOOLS_VERSION}" \
        -o /out/mongorestore ./mongorestore/main

# --- runtime image --------------------------------------------------------------
# Pinned to the Node 24 line: node:lts moved to Node 26 on 2026-10-28, and a
# major Node upgrade should be a deliberate change, not a side effect of a
# rebuild. Pin the patch release so a cached base can't keep a version with
# known CVEs (24.21.0: BSA-2026-105481 et al., fixed in 24.22.1; 24.22.2:
# CVE-2026-123863 et al., fixed in 24.22.3; 24.22.3: CVE-2026-143941 et al.,
# fixed in 24.24.0).
FROM node:24.24.0-alpine3.24

# Pull the latest Alpine security patches at build time, then install
# util-linux (provides `ionice`, needed when
# OPENINC_MONGO_BACKUP_NICE_BACKUP=true wraps mongodump in
# `nice -n 19 ionice -c 3 …`). `nice` itself ships with busybox so no extra
# package is needed for the CPU-priority side. Rebuild the image periodically
# to pick up new CVE fixes from the upstream Alpine repos.
# zlib 1.4-r0 (CVE-2026-4738) and musl 1.2.6-r6 (CVE-2026-107891) are only
# in Alpine edge so far; 3.24 still has zlib 1.3.2-r1 and musl 1.2.6-r3.
# Likewise busybox 1.38.0-r9 (CVE-2026-140044): 3.24 only has the backport
# 1.37.0-r32, which Docker Scout still flags, so take busybox,
# busybox-binsh and ssl_client (all built from the busybox source package)
# from edge too.
# Pull just those (plus musl-utils, built from the same musl source package)
# from edge in a separate `apk add`, so util-linux and everything else stay
# on the stable branch. They depend only on libc (ssl_client also on
# libssl3/libcrypto3) and keep their sonames (libz.so.1,
# libc.musl-*.so.1). Drop the edge repository once 3.24 ships the fixed
# versions.
# libssl3/libcrypto3 >= 3.5.9-r2 (CVE-2026-107493, CVE-2026-124709) are in
# 3.24 now, so they come from the stable branch; the version constraint
# makes the build fail instead of shipping an older cached package.
RUN apk update \
    && apk upgrade --no-cache \
    && apk add --no-cache util-linux \
        'libssl3>=3.5.9-r2' 'libcrypto3>=3.5.9-r2' \
    && apk add --no-cache --repository=https://dl-cdn.alpinelinux.org/alpine/edge/main \
        'zlib>=1.4-r0' 'musl>=1.2.6-r6' 'musl-utils>=1.2.6-r6' \
        'busybox>=1.38.0-r9' 'busybox-binsh>=1.38.0-r9' 'ssl_client>=1.38.0-r9'

# mongodump/mongorestore built above with patched Go modules.
COPY --from=mongo-tools /out/mongodump /out/mongorestore /usr/local/bin/

WORKDIR /app

# Install Node.js dependencies, then strip the package managers out of the
# runtime image. npm vendors its own dependency tree and even npm@latest still
# bundles ip-address 10.2.0 (CVE-2026-69192), so upgrading npm cannot clear it
# -- and nothing at runtime shells out to npm/npx/yarn, only to
# mongodump/mongorestore. Removing them in the same layer as the install keeps
# them out of the final image entirely. Keep this combined: splitting the rm
# into its own RUN leaves the files in an earlier layer.
COPY package*.json ./
RUN npm install --omit=dev \
    && rm -rf /usr/local/lib/node_modules/npm \
              /usr/local/lib/node_modules/corepack \
              /usr/local/bin/npm \
              /usr/local/bin/npx \
              /usr/local/bin/corepack \
              /usr/local/bin/yarn \
              /usr/local/bin/yarnpkg \
              /opt/yarn-v* \
              /root/.npm

# Bundle app source
COPY src ./src
COPY public ./public

# Ensure src/index.js is executable if necessary, though it is usually invoked via node
RUN chmod +x src/index.js

# Entrypoint configures node to run the CLI standard tool properly.
# --max-old-space-size caps the V8 heap so a runaway backup OOMs Node cleanly
# instead of the Linux OOM killer choosing mongod.
ENTRYPOINT ["node", "--max-old-space-size=1024", "src/index.js"]

# Default command if none is supplied
CMD ["--help"]
