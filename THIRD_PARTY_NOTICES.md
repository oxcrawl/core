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

## Native cryptography

The Worker executable statically links native cryptography from AWS-LC and
ring. `NATIVE_CRYPTO_LICENSES.txt` contains license texts from the locked
`aws-lc-rs`, `aws-lc-sys`, and `ring` packages, including their vendored
code. Two referenced AWS-LC license files omitted by the crates.io archive
come from the AWS-LC revision pinned by that archive's source commit.
[AWS-LC crate](https://crates.io/crates/aws-lc-sys/0.47.0) ·
[Pinned AWS-LC source](https://github.com/aws/aws-lc/tree/cd481c207e38f06aeb5766f4a1cdfce10a4c0af8) ·
[ring crate](https://crates.io/crates/ring/0.17.14)

Worker and Browser images install the file under
`/usr/share/doc/oxcrawl-worker/`. The native Worker bundle includes the same
file alongside the executable. When updating these crates, refresh these
texts from the locked releases and check their native sources for additional
license files.

## Additional Rust dependencies and embedded data

`SUPPLEMENTAL_DEPENDENCY_LICENSES.txt` contains license texts for the locked
`alloc-stdlib`, `async-stream`, `async-stream-impl`, `base64-simd`,
`brotli-decompressor`, `prost`, `selectors`, and `vsimd` versions. The
`async-stream` and `brotli-decompressor` entries use the original crate
license files. These preserve attribution that an automated license report
can omit when it falls back to generic text. The `selectors` source includes
MPL-2.0 notices that point to Mozilla's published license, and its unmodified
crate source is available in `vendor/selectors-0.41.0/` in the native source
archive. The file records the source of each text.

The same file carries the Apache-2.0 license and upstream NOTICE for the
vendored `pdftotext-rs` text library, the BSD-3-Clause notices for its Adobe
Glyph List and CMap data, and the original terms for the Zapf Dingbats
mapping. The source archives include the pinned library under
`third_party/pdftotext-rs/`, including its original notices and Core's
changes. Core's Zapf table joins Adobe AFM character codes to Adobe's ITC
Zapf Dingbats Glyph List.
[pdftotext-rs upstream](https://github.com/Opex-Technologies-Pte-Ltd/pdftotext-rs/tree/3da23605a23e2bc29c64d352014ab11ac8a87414/pdftotext-rs) ·
[Adobe CMap resources](https://github.com/adobe-type-tools/cmap-resources) ·
[Zapf Dingbats Glyph List](https://github.com/adobe-type-tools/agl-aglfn/blob/4036a9ca80a62f64f9de4f7321a9a045ad0ecfd6/zapfdingbats.txt)

Worker and Browser images install the file under
`/usr/share/doc/oxcrawl-worker/`. The native Worker binary and source bundles
include the same file.
[Mozilla Public License 2.0](https://www.mozilla.org/en-US/MPL/2.0/)

## Ubuntu runtime packages

The Worker and Browser images use Ubuntu 26.04. In each image,
`/usr/share/doc/oxcrawl-worker/ubuntu-packages.tsv` records installed binary
packages, architectures and versions, matching source package versions, and
the locations of the original copyright files under `/usr/share/doc`.
[Ubuntu package archive](https://archive.ubuntu.com/ubuntu/)

The Browser image uses Chromium and Chromium Common built for Ubuntu 26.04
by xtradeb. Its build verifies the exact package checksums. The corresponding
source is published in the same archive.
[xtradeb Chromium packages and source](https://ppa.launchpadcontent.net/xtradeb/apps/ubuntu/pool/main/c/chromium/)
