---
tags: [project]
---

# Roadmap

## Done

Phases 2.0 (stages 0–8: core extraction, transports, peer layer, reliability, security, discovery, Unity adapter), 2.1 (stages 9–14: hardening, protocol v2, factories, congestion control, packet authentication, usability) and 2.2 (stages 15–21: zero allocation, protocol v3, session services, WebSocket and listeners, relay, scale, docs), followed by a full review — see [Decision log](Decision%20log.md).

## Next

Towards 2.0.0, on protocol v4 ([Handshake v4](../3%20Internals/Handshake%20v4.md)):

- [x] Protocol v4: key exchange that works on every runtime, extension points, application id, relay protocol version.
- [x] Verified in Unity 2021.3 (Mono) and 6000.2 (IL2CPP) on Windows.
- [x] Behaviour fixes: reliable data never dropped silently when the event queue overflows; one backpressure rule for sends; UDP loss mid-session degrades to the stream link instead of closing; ordered channels keep send order under backpressure.
- [x] Tests on .NET 8 and .NET 10, CI on Windows, Linux and macOS, public API checked against 2.0.0-rc.5 during packaging.

## Release checklist for 2.0.0

The completed milestones above describe earlier builds. Run the checks below on the actual candidate. Record the core and adapter commits, resolved package versions, OS, device, Unity version and backend alongside the logs. Repeat affected checks after a fix.

### Before tagging a release candidate

- [ ] Review the [candidate changes](../../CHANGELOG.md) and run [both test suites](Tests.md) repeatedly under load. Check the order of large and short messages, cancellation while switching from UDP to TCP, and shutdown when one link stalls.
- [ ] Exercise simultaneous approval, timeout and server stop. Require at most one open event, a matching close for every open, no stale connections or occupied slots and a successful restart. Include cancellation during listener startup.
- [ ] Check the candidate as both client and server against released v4 peers. Verify encrypted echo, feature negotiation, explicit rejection of untrusted peers and fallback when a peer lacks optional features. Client identity requires support on both sides.
- [ ] Match the candidate commit to successful Windows, Linux and macOS CI, NativeAOT Echo, API validation, package builds and docs checks. The tag workflow alone runs tests on Linux.

### Before the stable tag

| Target | Required evidence |
|---|---|
| Clean install | Install NuGet in an empty application. Resolve the adapter and exact core from the registry in an empty Unity project. Inspect the lock file and import all samples. |
| Unity desktop | Check the declared minimum Unity version, 2021.3 Mono and Unity 6 IL2CPP. Run PlayMode and standalone tests on supported desktop targets. Include Windows and macOS. |
| Android and iOS | Run on physical ARM64 devices. Record model, OS and backend. Check host and client, pause, resume, reconnect after a network change and permissions for LAN discovery. |
| LAN and VPN | Use two machines. Check discovery in both directions, interface selection, explicit targets, connection and file integrity. Verify behaviour with broadcast filtered. |
| Internet and relay | Use separate networks. Exercise direct UDP for over 65 s, then block it and confirm delivery via relay. Repeat with direct mode disabled, relay restart, ordered traffic and a full send queue. |
| Long sessions | Run concurrent ordered transfers and low-latency traffic under loss. Record memory, latency, throughput and reconnect counts, and compare with the previous candidate. |

Resolve failures or explicitly revise the supported targets before release. See [Releasing](Releasing.md) for publication order and [Known limitations](Known%20limitations.md) for platform and performance trade-offs.

## After 2.0.0, without breaking v4

- [ ] Reliable-ordered throughput (extended reliability format under a feature bit) — [Known limitations](Known%20limitations.md).
- [ ] Connection migration for clients whose address changes (feature bit).
- [ ] JavaScript/TypeScript browser client over WebSocket (separate repo), then Unity WebGL.
- Out of scope for the core: codecs, object replication, RPC frameworks — they belong in packages on top.
