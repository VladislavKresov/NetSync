---
tags: [internals, diagram]
---

# Send path

`client.SendAsync(channel, data)` — the server side ([NetConnection](../Code/Peers/NetConnection.md) → [NetServer](../Code/Peers/NetServer.md)) is the same with `SendToLinkAsync`.

```mermaid
flowchart TD
  a["SendAsync(channel, data)"] --> b["NetConfig.ResolveOutgoing<br/>channel exists, size ≤ MaxMessageSize"]
  b --> c{"channel needs<br/>transform?"}
  c -- "compression / encryption" --> d["ChannelTransform.Encode<br/>Deflate → cipher, [flags] prefix<br/>(pooled buffer)"]
  c -- no --> e
  d --> e{"Route by slot"}
  e -- "UDP, mode ≠ Unreliable" --> r["ReliableEndpoint<br/>seq, window, cwnd,<br/>fragments ≥ FragmentSize"]
  e -- "stream slot or UDP Unreliable" --> f["prefix [MsgData][channel]<br/>(cached, no allocation)"]
  r --> g
  f --> g["SendOnLinkAsync / SendToLinkAsync"]
  g --> h{"key exchange?"}
  h -- yes --> i["LinkSecurity.WrapPooled<br/>[MsgSecure][counter][tag][inner]"]
  h -- no --> j
  i --> j{"transport"}
  j -- TCP --> k["frame [Data][len][body]<br/>≥ 64 KB → BulkSender fragments"] --> q["SendQueue<br/>priority, coalesce ≤ 64 KB"] --> sock1["socket write<br/>(drain loop)"]
  j -- UDP --> u["DatagramBatcher.Enqueue<br/>copy into destination's batch"] --> drain["drain loop: one datagram<br/>per batch (≤ 1200 B)"] --> sock2["socket send"]
  j -- "WebSocket / relay stream" --> m["MessageLink → SendQueue<br/>one message per packet"] --> sock3["WebSocket / relay frame"]
```

## Rules this path keeps

- **Caller memory is read only before `SendAsync` returns.** Every copy happens synchronously (into a pooled frame, a batch, a reliable `PendingPacket`); bulk paths copy the rest the moment they would have to wait ([BulkSender](../Code/Transports/BulkSender.md), [ReliableEndpoint](../Code/Pipeline/Reliability/ReliableEndpoint.md)).
- **No allocation per message**: cached prefixes, pooled buffers, struct jobs, `AsyncSignal` wake-ups ([Pooled](../Code/Internal/Pooled.md), [AsyncSignal](../Code/Internal/AsyncSignal.md), [SendQueue](../Code/Sending/SendQueue.md), [DatagramBatcher](../Code/Transports/Udp/DatagramBatcher.md)).
- **A lone message is never delayed**: queues wake their drain loop at once; batching only packs what arrives while a socket call is in progress ([UDP batching](UDP%20batching.md)).
- **Backpressure.** Stream sends wait for queue space. Each priority queues a whole message before starting the next one, including fragments that wait for the byte budget. Other priorities and keepalives can still make progress. Reliable UDP sends wait for window capacity. UDP batches are capped at 256 KB per destination and excess datagrams can be dropped.

Code: [NetClient](../Code/Peers/NetClient.md) (`SendAsync`, `Route`, `SendOnLinkAsync`), [ChannelTransform](../Code/Peers/ChannelTransform.md), [PeerProtocol](../Code/Peers/PeerProtocol.md) (`DataPrefix`), [LinkSecurity](../Code/Pipeline/Security/LinkSecurity.md), [PacketProtocol](../Code/Transports/PacketProtocol.md), [TcpTransport](../Code/Transports/Tcp/TcpTransport.md), [UdpTransport](../Code/Transports/Udp/UdpTransport.md), [MessageLink](../Code/Transports/MessageLink.md).
