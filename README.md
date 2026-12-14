# SonoCast

Cross-platform playback control, device handoff ("Spotify Connect" style),
and synchronized group listening ("Jam") for music players.

One Rust core library (`sonocast`), consumed three ways:

- Direct Cargo dependency by Rust players (ytm-rs integration planned).
- UniFFI Kotlin bindings over JNA for Android and JVM desktop apps
  (SimpMusic integration planned).
- UniFFI Swift bindings in an `.xcframework` for iOS and macOS
  (standalone client planned).

Transports:

- mDNS discovery + TCP on the local network (interface filtering keeps VPN
  adapters out of the way).
- Optional Wi-Fi Direct / Soft-AP offline peer-to-peer (Windows, Android,
  Linux host; iOS and macOS join).
- Cloudflare Workers + Durable Objects relay for remote rooms. All links are
  end-to-end encrypted; the relay reads nothing.

Features: remote transport and queue, handoff of one active output between
devices, multi-device playback kept in sync (start alignment, rate nudging,
micro-seeks), QR / PIN / deep-link pairing, per-device volume and sink control.

## Status

Pre-release, under active development. Track work in the issue tracker.

## License

MIT. See [LICENSE](LICENSE).
