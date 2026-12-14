# Security-Changelog

Behobene und offene Sicherheitslücken in den Abhängigkeiten von crashsafe. Ausgeliefert als Image `openinc/crashsafe:latest`. Neueste Einträge oben.

**Neue Einträge** oben einfügen: Datum, Commit, Pakete mit alter → neuer Version, behobene Advisories (CVE, Schwere, GHSA-Link) und gegebenenfalls nötige Code-Anpassungen.

## Offene Punkte

| Thema | Stand |
| ----- | ----- |
| busybox, busybox-binsh, ssl_client, zlib, musl, musl-utils aus Alpine edge | Die Fix-Versionen kommen aus `alpine/edge/main`, weil Alpine 3.24 sie nicht (busybox 1.38.0-r9, musl ≥ 1.2.6-r6) bzw. bei Einführung nicht hatte. Die edge-Quelle im `Dockerfile` entfernen, sobald 3.24 die Versionen ausliefert und Docker Scout sie akzeptiert. |

## 2026-12-13 · Commit folgt

Anlass: Docker-Scout-Scan von `openinc/crashsafe:latest` vom 13.12.2026. Das Basis-Image der Runtime-Stage wurde von `node:24.22.3-alpine3.24` auf `node:24.24.0-alpine3.24` gehoben (neuester Node-24-Patch, Alpine bleibt 3.24). Code-Anpassungen waren nicht nötig, nur das `Dockerfile` wurde geändert.

- **node** 24.22.3 → 24.24.0
  - CVE-2026-143941 · hoch
  - CVE-2026-143942 · hoch
  - CVE-2026-143948 · hoch
  - CVE-2026-143943 · hoch
  - CVE-2026-143937 · mittel
  - CVE-2026-143938 · mittel
  - CVE-2026-143940 · mittel
  - CVE-2026-143947 · mittel
  - CVE-2026-144276 · mittel
  - CVE-2026-144277 · mittel
  - CVE-2026-144275 · mittel
  - CVE-2026-143884 · mittel
  - CVE-2026-143936 · mittel
  - CVE-2026-144283 · mittel
  - CVE-2026-123873 · niedrig

## 2026-12-09 · c931192

Anlass: Docker-Scout-Scan von `openinc/crashsafe:latest` vom 09.12.2026. Der MongoDB-Treiber wurde als direkte Abhängigkeit per Major-Update von 6.21.0 auf 7.10.0 gehoben (mit bson 7.3.4 und mongodb-connection-string-url 7.0.3). Weil Treiber v7 Node.js ≥ 20.19.0 voraussetzt, steht das jetzt in `engines` und in der README (das Image nutzt Node 24). Code-Anpassung in `src/restore.js`: `Collection.drop()` liefert seit v7 `false`, statt bei fehlender Collection `NamespaceNotFound` zu werfen. Gezählt wird deshalb über den Rückgabewert, die nicht mehr erreichbaren `catch`-Zweige sind entfernt.

- **mongodb** 6.21.0 → 7.10.0
  - CVE-2026-126837 · kritisch · Incorrect Behavior Order: Validate Before Canonicalize ([GHSA-qmhq-mh7j-xr7c](https://github.com/advisories/GHSA-qmhq-mh7j-xr7c))
  - CVE-2026-119179 · hoch · Sensitive Information in Resource Not Removed Before Reuse ([GHSA-77w5-j825-v4qm](https://github.com/advisories/GHSA-77w5-j825-v4qm))

## 2026-12-01 · a30075e

Anlass: Docker-Scout-Scan von `openinc/crashsafe:latest` vom 01.12.2026. libssl3/libcrypto3 kommen jetzt mit Mindestversion aus dem stabilen Alpine-3.24-Zweig statt aus edge; busybox, busybox-binsh und ssl_client werden aus Alpine edge auf 1.38.0-r9 gehoben, weil Docker Scout den 3.24-Backport 1.37.0-r32 weiterhin als verwundbar meldet. Code-Anpassungen waren nicht nötig, nur das `Dockerfile` wurde geändert.

- **libssl3** 3.5.9-r1 → 3.5.10-r0
  - CVE-2026-107493 · hoch · Use-After-Free in PEM_X509_INFO_read_bio_ex() when appending to a caller-supplied stack fails
  - CVE-2026-124709 · hoch · Unbounded Memory Retention in QUIC Server for Rejected Streams
- **libcrypto3** 3.5.9-r1 → 3.5.10-r0
  - CVE-2026-107493 · hoch · Use-After-Free in PEM_X509_INFO_read_bio_ex() when appending to a caller-supplied stack fails
  - CVE-2026-124709 · hoch · Unbounded Memory Retention in QUIC Server for Rejected Streams
- **busybox** 1.37.0-r31 → 1.38.0-r9
  - CVE-2026-140044 · niedrig
- **busybox-binsh** 1.37.0-r31 → 1.38.0-r9
  - CVE-2026-140044 · niedrig
- **ssl_client** 1.37.0-r31 → 1.38.0-r9
  - CVE-2026-140044 · niedrig
