---
tags: [guide]
---

# Typed messages and streams

## Typed messages

```csharp
public struct Chat : INetMessage {
    public string Author, Text;
    public void Write(NetWriter w) => w.WriteString(Author).WriteString(Text);
    public void Read(NetReader r) { Author = r.ReadString(); Text = r.ReadString(); }
}

var registry = new NetMessageRegistry().Register<Chat>(1);   // same ids on both sides
var serverMessenger = new NetServerMessenger(server, registry);
serverMessenger.On<Chat>((connection, chat) => _ = serverMessenger.BroadcastAsync(0, chat));
var messenger = new NetClientMessenger(client, registry);
messenger.On<Chat>(chat => Console.WriteLine($"{chat.Author}: {chat.Text}"));
await messenger.SendAsync(0, new Chat { Author = "Anna", Text = "hi" });
```

- Wire format `[id: var-uint][body]`; no reflection (IL2CPP/AOT-safe).
- Struct messages cost **no allocation** either way: sends serialize into a per-thread writer, dispatch reads a copy-on-write handler table without locks.
- Unknown ids and malformed bodies raise `UnknownMessage` / `MalformedMessage` instead of throwing.

Modules: [NetMessages](../Code/Messaging/NetMessages.md) (`INetMessage`, `NetMessageRegistry`, `MessageDispatcher`, messengers), [NetWriter](../Code/Serialization/NetWriter.md), [NetReader](../Code/Serialization/NetReader.md).

## Serialization primitives

[NetWriter](../Code/Serialization/NetWriter.md) / [NetReader](../Code/Serialization/NetReader.md): little-endian primitives, LEB128 var-ints (ZigZag for signed), length-prefixed UTF-8, GUIDs. The reader throws only `EndOfStreamException` on truncated or hostile input — any length prefix beyond the remaining bytes included.

## Streams: files of any size

```csharp
// Server setup, before accepting connections. Stream ids are local to the sender.
server.ConnectionOpened += connection => {
    var receiver = new NetStreamReceiver(_ =>
        File.Open(Path.Combine(downloads, Path.GetRandomFileName()), FileMode.CreateNew));
    receiver.StreamCompleted += info => Console.WriteLine($"got {info.Name}");
    receiver.StreamFailed += (info, reason) => Console.WriteLine($"{info.Name} failed ({reason})");
    connection.Tag = receiver;
};
server.MessageReceived += (connection, channel, data) => {
    if (channel == 3 && connection.Tag is NetStreamReceiver receiver) receiver.HandleMessage(data);
};
server.ConnectionClosed += (connection, _) => (connection.Tag as NetStreamReceiver)?.Dispose();

// Client, once connected
using var file = File.OpenRead("level.pak");
await client.SendStreamAsync(3, file, name: "level.pak");
```

```mermaid
sequenceDiagram
  participant S as Sender (SendStreamAsync)
  participant L as Link (backpressure)
  participant R as NetStreamReceiver
  S->>L: Begin [id, length, name]
  loop until the source ends
    S->>L: Chunk [id, up to 256 KB]
    Note over S,L: SendAsync waits while the queue or window is full
    L->>R: chunk written to the destination stream
  end
  S->>L: End [id]
  R->>R: length check, flush, StreamCompleted
```

- Memory stays at a few MB: backpressure of the [SendQueue](../Code/Sending/SendQueue.md) or the reliable window paces the reader.
- Use an ordered reliable channel dedicated to streams, ideally `ChannelPriority.Low`.
- `SendStreamAsync` completes when the sender has handed the final message to the transport. If the sender needs to know the file was saved, send a reply from `StreamCompleted` and wait for it before disconnecting. The FileTransfer sample does this for one file per connection.
- Create the downloads directory first. Use local file names, enforce your own storage quota and clean up partial files on failure.
- The receiver opens at most `MaxActiveStreams` (16) at once (`StreamRefused` beyond), ends a stream with `StreamFailed` when the destination can't be written, and the name comes from the remote — sanitize it.

Module: [NetStreams](../Code/Streams/NetStreams.md). Sample: [FileTransfer](Samples.md#filetransfer).
