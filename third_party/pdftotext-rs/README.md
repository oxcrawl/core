# pdftotext-rs in Core

This is the native text library from pdftotext-rs 0.1.0, upstream revision
`3da23605a23e2bc29c64d352014ab11ac8a87414`. Its source is Apache-2.0.
The original license, NOTICE, and embedded data licenses accompany it.
The glyph lists and CMaps are Adobe data under BSD-3-Clause.

Core's copy keeps text extraction and removes the CLI, WebAssembly and image
extraction. It uses lopdf with default features disabled, keeps paint order
for Core's extraction entry point, bounds text and stream decoding, and
distinguishes output byte limits from parser work limits.

[Upstream source and clean-room contribution rules](https://github.com/Opex-Technologies-Pte-Ltd/pdftotext-rs/tree/3da23605a23e2bc29c64d352014ab11ac8a87414/pdftotext-rs)
