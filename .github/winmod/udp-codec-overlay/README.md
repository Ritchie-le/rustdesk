# UDP / codec source overlay

This is a source-only bundle, not a compiled or runtime-validated release.

The sibling `apply_windows_wg_changes.py` applies the existing PocketDesk branding patches first, then calls `apply_udp_codec_overlay.py` automatically. Do not copy an older branding script over this version. `--extract-wg-socks` is unchanged and does not apply the overlay.

`python .github/winmod/apply_udp_codec_overlay.py --repo-root PATH --verify` checks installed sources without writes. The normal apply command first checks all files against either the reviewed branding baseline or the desired output, accepting CRLF/LF checkout differences. Unknown source changes or bundle checksum failures abort before writes. It does not run Cargo, Flutter, bridge generation or deployment. Preserve the full files/ directory and manifest.json together.

After intentional source edits, refresh this bundle with the root implementation directory's export_windows_overlay.py. The current source inventory and original baselines are required to refresh it correctly. The final compilation plan will describe MSRV, optional realtime-quic feature, generated protobuf and tests. Neither a successful overlay nor its hash check proves that product code compiles or fixes live network jitter.
