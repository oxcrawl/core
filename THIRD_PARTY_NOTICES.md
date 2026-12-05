# Notices for bundled third-party files

## DigiCert Trusted Root G4

Core embeds the DigiCert Trusted Root G4 certificate in its original DER
encoding to verify RFC 3161 timestamp receipts. The source copy is at
`crates/core/src/timestamp/digicert-root-g4.der`. Its SHA-256 fingerprint is
`552f7bdcf1a7af9e6ce672017f4f12abf77240c78e761ac203d1d9d20ac89988`.
[DigiCert's certificate repository](https://knowledge.digicert.com/general-information/digicert-trusted-root-authority-certificates)

The `response.tsr` and `inclusion.tsr` test files under
`crates/core/src/timestamp/fixtures/` retain the DigiCert timestamp responses
for the corresponding test requests, including their certificate chains.

DigiCert retains rights in the certificates it issues. Section 9.5 of the
Public Trust CP/CPS covers certificate reproduction and distribution. It
requires that certificates be kept in full and that use follow the Relying
Party Agreement.
[DigiCert Public Trust CP/CPS](https://www.digicert.com/content/dam/digicert/pdfs/legal/digicert-public-trust-cp-cps-v7-10.pdf) ·
[DigiCert Legal Repository](https://www.digicert.com/legal-repository)

## Debian runtime packages

The Worker and Browser images include Debian software. In each image,
`/usr/share/doc/oxcrawl-worker/debian-packages.tsv` records installed binary
packages, their architectures and versions, the matching Debian source package
and version, and the location of each package's copyright file. The copyright
files are supplied by the Debian packages under `/usr/share/doc`.
[Debian Policy Manual](https://www.debian.org/doc/debian-policy/ch-docs.html#copyright-information)
