---
tags: [guide]
---

# Session services

## Server clock on the client

```csharp
double serverNow = client.ServerTimeMs;       // NaN until the first sync; compare with server.TimeMs
double error = client.ServerTimeAccuracyMs;   // worst case: half the best round trip
```

NTP-style: five quick round trips after joining, then one every 2 s; the estimate uses the minimum-RTT sample of the last eight, so a congested round trip can't skew it ([ClockSync](../Code/Peers/ClockSync.md), `MsgTimeRequest`/`MsgTimeResponse` in [PeerProtocol](../Code/Peers/PeerProtocol.md)). The server answers on the receive thread, prefers the UDP link. Measured error on loopback ≈ 0.001 ms.

## Connectionless queries (server browsers)

```csharp
server.QueryHandler = (from, request) => Encoding.UTF8.GetBytes($"{name}|{map}|{server.ConnectionCount}");
var result = await NetQuery.QueryAsync(serverEndPoint, ReadOnlyMemory<byte>.Empty, maxResponseSize: 512);
```

Safe on the open internet: a reply is never larger than the query (clients pad their queries), answers are rate-limited (1000/s token bucket), the handler runs on the UDP receive thread — keep it fast. [NetQuery](../Code/Discovery/NetQuery.md), [UdpServerTransport](../Code/Transports/Udp/UdpServerTransport.md).

## LAN discovery

```csharp
using var broadcaster = new LanServerBroadcaster("MyGame", serverPort: port) { Payload = Encoding.UTF8.GetBytes("Anna's game") };
broadcaster.Start();
using var listener = new LanServerListener("MyGame");
listener.ServerDiscovered += found => Console.WriteLine($"{found.EndPoint}: {Encoding.UTF8.GetString(found.Payload)}");
listener.Start();
```

Announced every 2 s from every active IPv4 interface — physical and virtual alike (Hamachi, Radmin VPN, ZeroTier, WireGuard) — to the interface's own subnet broadcast (e.g. `25.255.255.255` on Hamachi's /8, `26.255.255.255` on Radmin's) and to `255.255.255.255`. The subnet broadcast matters on Windows, which sends `255.255.255.255` out of one preferred interface only. `broadcaster.LocalAddresses.Add(…)` limits the interfaces (only the VPN, only the LAN); `broadcaster.ExtraTargets.Add(…)` adds destinations of your own (a known host's address). Falls back to an OS-chosen interface when the platform hides the interface list. [LanServerBroadcaster](../Code/Discovery/LanServerBroadcaster.md), [LanServerListener](../Code/Discovery/LanServerListener.md), [DiscoveryMessage](../Code/Discovery/DiscoveryMessage.md).

## Path MTU

After connecting, the client probes the path with don't-fragment datagrams (IPv4) and tells the server (`MsgPathMtu`); reliable UDP then uses fragments up to 1453 B instead of 1100 B. `NetConfig.MtuDiscovery` (on by default). [PathMtuProbe](../Code/Transports/Udp/PathMtuProbe.md), [Reliable UDP](../3%20Internals/Reliable%20UDP.md).

## Network simulator

```csharp
config.Simulation = new NetworkSimulation { LatencyMs = 80, JitterMs = 20, LossRate = 0.05, DuplicateRate = 0.01, Seed = 42 };
```

Wraps every link of that peer (datagram links get loss/duplication, stream links keep order). [NetworkSimulation](../Code/Transports/Simulation/NetworkSimulation.md), [SimulatedTransportFactory](../Code/Transports/Simulation/SimulatedTransportFactory.md).
