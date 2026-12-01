# Security-Changelog

Behobene und offene Sicherheitslücken in den Abhängigkeiten von crashsafe. Ausgeliefert als Image `openinc/crashsafe:latest`. Neueste Einträge oben.

**Neue Einträge** oben einfügen: Datum, Commit, Pakete mit alter → neuer Version, behobene Advisories (CVE, Schwere, GHSA-Link) und gegebenenfalls nötige Code-Anpassungen.

## Offene Punkte

| Thema | Stand |
| ----- | ----- |
| busybox, busybox-binsh, ssl_client, zlib, musl, musl-utils aus Alpine edge | Die Fix-Versionen kommen aus `alpine/edge/main`, weil Alpine 3.24 sie nicht (busybox 1.38.0-r9, musl ≥ 1.2.6-r6) bzw. bei Einführung nicht hatte. Die edge-Quelle im `Dockerfile` entfernen, sobald 3.24 die Versionen ausliefert und Docker Scout sie akzeptiert. |

## 2026-12-01 · Commit folgt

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
