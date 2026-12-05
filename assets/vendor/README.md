# Bundled browser libraries

The panel serves these from the binary itself, so that it works on a machine
with no Internet: nothing is fetched from a CDN.

| Library | Version | Source | SHA-256 of the archive | Licence |
|---|---|---|---|---|
| Scalar API Reference | 1.86.2 | https://registry.npmjs.org/@scalar/api-reference/-/api-reference-1.86.2.tgz | `5ada8fd20ede0a4632afac7a884355570dbd492c930b7fedd418c1abc43e7a46` | MIT (stated in its `package.json`; the archive has no licence file), bundled code under its own licences (`scalar-1.86.2/THIRD_PARTY_NOTICES`) |

From Scalar only `dist/browser/standalone.js` is kept, compressed with
`gzip -9n` as `standalone.js.gz`, and served as it is with
`Content-Encoding: gzip`: 1.4 MB in the binary instead of 4.9 MB. The
uncompressed file's SHA-256 is
`9c2550d5bed57792648ed66ebee83c02eec8406d9799249a10ddf1227d2c1dee`.

To update it, download the versioned npm archive and check its checksum,
compress the same file into a new versioned directory with the
`THIRD_PARTY_NOTICES` next to it, point `src/panel/docs.rs` at it and remove
the old one. Then open the reference with the network off and check that
it still asks for nothing outside (the browser's network tab): its options
for telemetry, fonts and proxy are set there.
