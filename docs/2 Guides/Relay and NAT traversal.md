---
tags: [guide]
---

# Relay and NAT traversal

A player-hosted server behind a home router can't accept connections from the internet. [NetRelayServer](../Code/Relay/NetRelayServer.md) — run anywhere with a public address — gives it a **room**; players join by room code.

```csharp
// The relay
using var relay = new NetRelayServer();
await relay.StartAsync(7000);

// The host (behind NAT): keeps serving LAN clients directly, adds the room as extra listeners
var room = new RelayRoom(RelayRoom.NewRoomCode()) { RelayEndPoint = relayEndPoint };
server.AddListener(TransportType.Tcp, room.Tcp, 0);
server.AddListener(TransportType.Udp, room.Udp, 0);
await server.StartAsync(7777);

// A player
var join = new RelayRoom("K7QX2M");
clientConfig.TransportFactories[TransportType.Tcp] = join.Tcp;
clientConfig.TransportFactories[TransportType.Udp] = join.Udp;
await client.ConnectAsync("relay.example.com", 7000);
```

A relay is open to any host by default. Set `NetRelayServer.AccessKey` and the same `RelayRoom.AccessKey` on your hosts to let only your application open rooms; players still need nothing but the room code.

```mermaid
flowchart LR
  subgraph HomeA["Host's home network"]
    host["NetServer (host)"]
    lan["LAN player"] -->|"direct, port 7777"| host
  end
  subgraph Internet
    relay["NetRelayServer<br/>room K7QX2M"]
  end
  subgraph HomeB["Player's network"]
    player["NetClient"]
  end
  host <-->|"control + stream (TCP)"| relay
  player <-->|"stream slot (always)"| relay
  player <-.->|"UDP: direct after hole punching,<br/>else through the relay"| host
```

## What travels where

| Traffic | Path |
|---|---|
| Stream slot (TCP channels) | always through the relay (TCP can't be hole-punched reliably) |
| Datagram slot (UDP channels) | direct after hole punching; through the relay when the NATs don't allow it (two symmetric NATs), or when the direct path goes quiet |
| Application messages | a key exchange authenticates the envelopes. Only channels configured with `encryption: true` hide their payloads from the relay. See [Security](Security.md) for peer authentication. |

**Direct application data.** Configure only UDP channels (`ReliableOrdered` replaces TCP) and register only `room.Udp`. After a successful punch, UDP payloads bypass the relay. Room control and registration refreshes still use it. Setting `AllowDirect = false` on either side keeps UDP on the relay.

**Relay restarts:** the host reclaims its room in the background (0.5 → 30 s backoff); clients reconnect through their own `ReconnectPolicy`.

How it works: [Relay internals](../3%20Internals/Relay%20internals.md). Modules: [RelayRoom](../Code/Relay/RelayRoom.md), [RelayHostSession](../Code/Relay/RelayHostSession.md), [RelayStreamTransports](../Code/Relay/RelayStreamTransports.md), [RelayDatagramTransports](../Code/Relay/RelayDatagramTransports.md), [RelayProtocol](../Code/Relay/RelayProtocol.md). Sample: [Relay](Samples.md#relay).
