---
tags: [internals, diagram]
---

# Relay internals

## Registration and hole punching

```mermaid
sequenceDiagram
  autonumber
  participant H as Host (behind NAT A)
  participant R as NetRelayServer
  participant C as Client (behind NAT B)
  H->>R: TCP HostHello [room]
  R-->>H: HostWelcome [secret]
  H->>R: UDP HostRegister [room, secret] (repeated every 5 s: keeps NAT A open)
  R-->>H: HostRegistered
  C->>R: TCP ClientHello [room] (stream slot)
  R-->>H: PeerOpen [client id]
  C->>R: UDP ClientRegister [room, nonce]
  R-->>C: ClientRegistered [client id, host public endpoint]
  R->>H: Introduce [client id, nonce, client public endpoint]
  par both sides punch
    C->>H: Punch [id, nonce] to host public endpoint
  and
    H->>C: Punch [id, nonce] to client public endpoint
  end
  Note over C,H: first datagram straight from the other side proves the path
  C->>H: DirectData [id, nonce, packet]
  H->>C: DirectData [packet]
  Note over C,H: until then (and when the direct path goes quiet): RelayData via the relay
```

- The relay introduces a nonce for a direct path. The host accepts peer-reflexive endpoints (the address the punch really came from). Use [peer authentication](../2%20Guides/Security.md) to verify peer identity.
- If punching fails or either side disables it, UDP stays on the relay. Payload confidentiality depends on key exchange and the channel's encryption setting on both paths.
- While UDP is direct, the client refreshes its registration on the first ping tick after five seconds. This keeps the relay route available past the 60-second idle timeout with the default ping interval.
- The stream slot always goes through the relay: PeerOpen / PeerData / PeerClose multiplex every stream client over the host's single control connection ([RelayHostSession](../Code/Relay/RelayHostSession.md), [FramedConnection](../Code/Relay/FramedConnection.md)).
- **Relay restart**: when the host's control connection drops while the room is in use, [RelayRoom](../Code/Relay/RelayRoom.md) reconnects with backoff (0.5 → 30 s) and raises `HostSessionRestored`; the host transports re-attach, the UDP side re-registers under the new secret and drops client records (ids restart on a new relay).

## Allocation-free forwarding

The relay and its transports receive into a reused `SocketAddress` and send to cached ones ([EndPointCache](../Code/Transports/Udp/EndPointCache.md)): no allocation per datagram on net8.0 (netstandard2.1 lacks the APIs).

## Testing without real NATs

[DatagramSocket](../Code/Relay/DatagramSocket.md) lets tests substitute port-restricted cone and symmetric NAT simulators. Tests count forwarded payload bytes separately from registration traffic. See [Tests](../5%20Project/Tests.md).

Modules: [NetRelayServer](../Code/Relay/NetRelayServer.md), [RelayRoom](../Code/Relay/RelayRoom.md), [RelayHostSession](../Code/Relay/RelayHostSession.md), [RelayStreamTransports](../Code/Relay/RelayStreamTransports.md), [RelayDatagramTransports](../Code/Relay/RelayDatagramTransports.md), [RelayProtocol](../Code/Relay/RelayProtocol.md), [FramedConnection](../Code/Relay/FramedConnection.md), [DatagramSocket](../Code/Relay/DatagramSocket.md). Guide: [Relay and NAT traversal](../2%20Guides/Relay%20and%20NAT%20traversal.md).
