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
`alloc-stdlib`, `base64-simd`, `prost`, `selectors`, and `vsimd` versions.
The file records the source of each text. The `selectors` source includes
MPL-2.0 notices that point to Mozilla's published license, and its unmodified
crate source is available in `vendor/selectors-0.41.0/` in the native source
archive. The other texts come from the upstream commits recorded in the
respective crate archives.

The same file includes Adobe's shared BSD-3-Clause notice for the Adobe
Glyph List 2.0 and ITC Zapf Dingbats Glyph List. The `pdf-extract` 0.12.1
tables contain the first Unicode code point from each of the 4,281 Adobe
Glyph List records and all 201 ITC Zapf Dingbats mappings.
[Adobe Glyph List 2.0](https://github.com/adobe-type-tools/agl-aglfn/blob/4036a9ca80a62f64f9de4f7321a9a045ad0ecfd6/glyphlist.txt) ·
[ITC Zapf Dingbats Glyph List](https://github.com/adobe-type-tools/agl-aglfn/blob/4036a9ca80a62f64f9de4f7321a9a045ad0ecfd6/zapfdingbats.txt)

The file also includes the Apache-2.0 license and attribution for the 27
glyph mappings taken from Apache PDFBox's `additional.txt` and merged into
the same Rust table.
[PDFBox glyph mappings](https://github.com/apache/pdfbox/blob/07d600ddf384d246969f63ba644386d236678a00/pdfbox/src/main/resources/org/apache/pdfbox/resources/glyphlist/additional.txt) ·
[pdf-extract change importing the mappings](https://github.com/jrmuizel/pdf-extract/commit/653308d29651ae3800259bc257caec3cd2446263)

The Adobe Core 14 font metrics notice preserves Adobe's redistribution
terms and the copyright and trademark notices from the 14 AFM files in
`afm-rs`. The generated Rust table contains all 4,172 glyph metric entries
from those files.
[Adobe AFM data in afm-rs](https://github.com/jrmuizel/afm-rs/tree/eb0f66ed2f5eda2fc6e1caa6efb8a3fa16742f28/assets) ·
[pdf-extract change generating the table](https://github.com/jrmuizel/pdf-extract/commit/a84e298c411fa9ca8aef57081eda740216af1b33)

Worker and Browser images install the file under
`/usr/share/doc/oxcrawl-worker/`. The native Worker binary and source bundles
include the same file.
[Mozilla Public License 2.0](https://www.mozilla.org/en-US/MPL/2.0/)

## Debian runtime packages

The Worker and Browser images include Debian software. In each image,
`/usr/share/doc/oxcrawl-worker/debian-packages.tsv` records installed binary
packages, their architectures and versions, the matching Debian source package
and version, and the location of each package's copyright file. The copyright
files are supplied by the Debian packages under `/usr/share/doc`.
[Debian Policy Manual](https://www.debian.org/doc/debian-policy/ch-docs.html#copyright-information)
