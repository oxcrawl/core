# pdftotext-rs in Core

This is the native text library from pdftotext-rs 0.1.0, upstream revision
`3da23605a23e2bc29c64d352014ab11ac8a87414`. Its source is Apache-2.0.
The original license, NOTICE, and embedded data licenses accompany it.
The glyph lists and CMaps are Adobe data under BSD-3-Clause.

Core's copy keeps text extraction and removes the CLI, WebAssembly and image
extraction. It shares the registry release of `lopdf` with Core's TDM metadata
reader, with default features disabled. It keeps paint order for Core's
extraction entry point, bounds text and stream decoding, and distinguishes
output byte limits from parser work limits. `NOTICE` and `THIRD_PARTY.md`
preserve the original upstream attribution.

[Upstream source and clean-room contribution rules](https://github.com/Opex-Technologies-Pte-Ltd/pdftotext-rs/tree/3da23605a23e2bc29c64d352014ab11ac8a87414/pdftotext-rs)

## Rebuild the Adobe CMap tables

The four `src/data/cid2uni/*.bin` tables and the 22 predefined maps in
`src/data/cjk-cmaps.bin.z` were reproduced from Adobe CMap Resources revision
`f5cf3bca7fdfeaceb77aa82847e974f2306c20b4` using the original generators.
Python linked against standard zlib 1.3.1 reproduces the compressed file byte
for byte. A different zlib implementation can compress the same payload
differently. [Pinned Adobe CMap resources](https://github.com/adobe-type-tools/cmap-resources/tree/f5cf3bca7fdfeaceb77aa82847e974f2306c20b4)

From this directory, generate the files in a temporary directory and compare
them with the checked-in copies.

```bash
work=$(mktemp -d)
git clone https://github.com/adobe-type-tools/cmap-resources.git "$work/adobe"
git -C "$work/adobe" checkout --detach f5cf3bca7fdfeaceb77aa82847e974f2306c20b4
mkdir -p "$work/cmaps" "$work/rebuild/src/data"
cp "$work"/adobe/Adobe-{CNS1-7,GB1-6,Japan1-7,Korea1-2}/CMap/* "$work/cmaps/"
cp -R scripts "$work/rebuild/"
python3 "$work/rebuild/scripts/gen-cid2unicode.py" "$work/cmaps"
python3 "$work/rebuild/scripts/gen-cjk-cmaps.py" "$work/cmaps"
for table in CNS1 GB1 Japan1 Korea1; do
    cmp "src/data/cid2uni/$table.bin" "$work/rebuild/src/data/cid2uni/$table.bin"
done
cmp src/data/cjk-cmaps.bin.z "$work/rebuild/src/data/cjk-cmaps.bin.z"
```
