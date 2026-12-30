# Changelog

Versions follow [Semantic Versioning](https://semver.org). The wire protocol has its own version, noted for each release: peers must speak the same one.

## 2.0.0-rc.10 — 2026-12-30

Wire protocol v4, compatible with 2.0.0-rc.5 through rc.9. Client identity requires rc.9 or later on both sides. No public API changes.

### Fixed
- Short messages can no longer overtake earlier fragments on the same TCP, WebSocket or relay stream channel, even while a previous send waits for queue space. Use a separate low-priority channel for background transfers.
- Sends waiting for a UDP-to-TCP switch keep their order per channel and respect cancellation.
- Disconnecting or disposing a client cancels an outstanding connection attempt. A disconnect handler can stop automatic reconnect.
- Server shutdown and kicks share one timeout across queueing and flushing on all links. Stopping during startup cancels pending binds and waits for rollback. Failed starts clear listener ports.
- Approval and close now update the connection table and capacity together. Late decisions cannot reopen a closed session. Immediate close callbacks follow the open callbacks, including a disconnect inside an open handler.
- Concurrent receivers share a single polled event budget. Incoming messages respect the application size limit independently of space reserved for protocol headers and encoding.
- Relay UDP registrations stay alive during direct traffic. Reusing an endpoint no longer leaves stale room members. Both peers can disable direct UDP and queued data precedes the peer-close notification.
- Restarting a room creates a fresh registration and stops the previous reconnect loop. Concurrent joins respect room and stream client limits.
- Connectionless queries enforce the requested reply size even when the request is larger.
- Stream receivers report destination open, write and close failures. Cancellation can complete while the abort notification waits for queue space. The FileTransfer sample waits for receiver confirmation and refuses to overwrite an existing file.

## 2.0.0-rc.9 — 2026-11-29

Wire protocol v4 (compatible with 2.0.0-rc.5 – rc.8; client identities need both sides on rc.9).

### Added
- Client identities — mutual authentication without passwords: `EncryptionConfig.ClientIdentity` on the client; on the server `EncryptionConfig.TrustedClientKeys` (an allow list) or `ConnectionRequest.ClientIdentityKey` in the approver, and `NetConnection.ClientIdentityKey` for the session. The client proves its key inside the encrypted Join (feature bit 3): observers can't see which client connects, and a proof can't be replayed or forwarded.
- Session binding for pairing by code: `NetClient.SessionBinding` and `NetConnection.SessionBinding` hold a value both ends share only when nobody sits in between; `PairingCode.FromBinding` turns it into digits for people to compare.
- `LanServerBroadcaster.LocalAddresses` (announce only from these interfaces) and `LanServerBroadcaster.ExtraTargets` (additional destinations).

### Changed
- LAN discovery works over virtual networks (Hamachi, Radmin VPN, ZeroTier, WireGuard): announcements go out of every active IPv4 interface whatever its type — virtual adapters used to be skipped — and to each interface's own subnet broadcast besides `255.255.255.255`, which Windows sends out of one preferred interface only.

## 2.0.0-rc.8 — 2026-11-22

Wire protocol v4 (compatible with 2.0.0-rc.5 – rc.7; only the sender's behaviour changed).

### Changed
- Reliable UDP channels keep their speed on links with delay, loss and reordering — VPN tunnels such as Hamachi or Radmin, Wi-Fi. 2 MB through `NetworkSimulation`: 20 ms + 1 % loss 276 → 959 KB/s, 20 ms + 3 % 187 → 659 KB/s, 5 ms jitter 825 KB/s → 28 MB/s.
  - Loss is detected by time (RACK, RFC 8985) instead of by counting packets: packets merely overtaken by later ones are no longer resent, and a resend that turns out needless undoes the slowdown it caused.
  - Congestion control tells random loss from congestion (TCP Veno): a loss without a queue building up costs a fifth of the window, recovered within a few round trips; a loss with a queue still halves it, so a real bottleneck stays protected.

## 2.0.0-rc.7 — 2026-11-22

Wire protocol v4 (compatible with 2.0.0-rc.5 and rc.6).

### Added
- A server can listen on one local address: `NetServer.StartAsync(IPAddress, int)` or `NetConfig.BindAddress` — loopback for a machine-local server (no firewall prompt), or one adapter's address (LAN, VPN). Also `NetRelayServer.BindAddress` and `TransportSettings.BindAddress` for custom transports.

### Fixed
- The UDP side of a server on a system without IPv6 dropped every datagram (the net8.0 build read IPv4 addresses with an IPv6 template), so clients fell back to TCP.
- `NetServer.StartAsync(0)` and `NetRelayServer.StartAsync(0)` could fail on Windows machines that reserve large UDP port ranges (Hyper-V, WSL, Docker): the port picked for TCP was often unusable for UDP. The protocol that picks the port now alternates between attempts, and only a taken port is retried — any other error fails at once.
- `NetWriter.WriteString` threw `ArgumentException` ("output byte buffer is too small") for any string that made the writer's buffer grow: the text was encoded into the buffer as it was before growing.

## 2.0.0-rc.6 — 2026-11-21

Wire protocol v4 (compatible with 2.0.0-rc.5; the new behaviour needs both sides on rc.6).

### Changed
- Losing UDP mid-session no longer disconnects: the UDP channels move to TCP and the connection stays (`IsDegraded` becomes true on both sides). Reliable messages still in flight are resent over TCP before newer ones — nothing is lost, duplicated or reordered. With `RequireAllTransports = true`, or a peer older than rc.6, losing UDP disconnects as before.

### Fixed
- A client link closed right after it opened could crash the process: its receive thread, starting late, read a disposed cancellation source. Client transports no longer dispose it.
- `ReliableOrdered` channels could deliver messages out of order when the application didn't await each send and the window was full: waiting sends raced for sequence numbers. Messages now take their sequence numbers in send order, all fragments of a message in a row.

### Added
- The public API is checked against 2.0.0-rc.5 on every build: a breaking change fails the package build.
- CI builds a sample as a NativeAOT binary and runs it (an encrypted connection over TCP and reliable UDP).
- Tests of the reliability layer in virtual time, fuzzing of every network parser, UDP loss mid-session through a proxy.
- Documentation uses standard Markdown links and reads on GitHub; CI checks every link.

## 2.0.0-rc.5 — 2026-11-18

**Wire protocol v4. Not compatible with 2.0.0-rc.1 – rc.4: update clients and servers together.** Protocol v4 is the stable contract from here on — later releases extend it through negotiated features instead of replacing it.

### Changed
- Every keyed connection (`PresharedKey` and `Ecdh`) now runs an ephemeral X25519 key exchange implemented by the library itself:
  - all modes, including `Ecdh` and server identities, work on every runtime — Unity Mono and IL2CPP included;
  - session keys are fresh for every session, so a recorded session cannot be sent again, and past sessions stay private if a key leaks later (this also applies to `PresharedKey` now).
- `NetIdentity` is an X25519 key pair: public and private keys are 32 bytes. **Identities created by earlier versions must be regenerated** and re-pinned on clients. `NetIdentity.IsSupported` is always `true`.
- A server proves its identity through the key exchange instead of a signature. A server that presents a pinned key without holding it is refused with `ConnectionRejection.ServerIdentity`.
- The relay protocol carries a version; a relay refuses peers of another version with a reason.

- A reliable message is never lost silently: with Polled delivery, when the event queue is full (`MaxPendingEvents`), the connection that receives data on a reliable channel is closed with the new `DisconnectReason.Overloaded`. Messages of unreliable channels are dropped as before.
- `SendAsync` on a stream channel waits for room when the send queue is full instead of throwing: await your sends and a slow connection slows the sender down. `BroadcastAsync` hands the message to every connection before waiting for any of them.
- A busy or paused process no longer drops healthy connections:
  - after a retransmission timeout the timeout stays doubled until a fresh acknowledgement arrives (as in TCP), so slow acknowledgements no longer cause storms of needless retransmissions;
  - a reliable channel gives up on a packet only after `PingTimeoutMs` of silence, not after a number of attempts alone;
  - keepalive counts the ping rounds the process actually ran: a local stall (a starved thread pool, a laptop waking up) is no longer blamed on the peer.
- UDP sockets no longer use a receive timeout to stop (it could lose datagrams on Linux and macOS); closing wakes the receive loop instead.
- Path MTU discovery is skipped where the OS can't forbid fragmentation (macOS): fragments keep the default size there.
- `NetworkSimulation` delivers each direction of each link on its own thread, without spinning: a slow handler delays only its own link, and the simulator uses no CPU while waiting. On Windows it raises the timer resolution to 1 ms while it runs.

### Added
- `NetConfig.AppId` and `NetConfig.AppProtocolVersion`: a server refuses clients of another application or application protocol version (`ConnectionRejection.ApplicationMismatch`).
- `NetRelayServer.AccessKey` / `RelayRoom.AccessKey`: a relay can restrict who may open rooms.
- `NetConfig.CloseFlushTimeoutMs` and `NetRelayServer.CloseFlushTimeoutMs`: how long a kick or shutdown waits for queued data to leave (1 s by default, as before).
- Tests run on .NET 8 and .NET 10; CI covers Windows, Linux and macOS.
- Extension points in the handshake (feature bits, extension block): unknown ones are ignored, so future releases stay compatible with v4.
- Reference vectors of protocol v4 (`ProtocolV4VectorsTests`, `tools/protocol-v4-vectors.py`).

### Unchanged
- `KeyExchangeMode`, `EncryptionConfig`, channels, events and the rest of the public API: existing code compiles as is.

## 2.0.0-rc.4 — 2026-11-10

Wire protocol v3.

- A kick or shutdown notice reaches the client before the connection closes (TCP, WebSocket, relay).
- A UDP server no longer shares its port with an unrelated IPv4 socket on Windows.
- Hole punching through a relay retries until a direct path exists.
- Packages are published by the release workflow: NuGet `NetSync` and the Unity package `com.netsync.core`.

## 2.0.0-rc.3 — 2026-11-01

Wire protocol v3. First public release candidate.
