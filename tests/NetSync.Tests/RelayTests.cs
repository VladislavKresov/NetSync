using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using NetSync.Diagnostics;
using NetSync.Peers;
using NetSync.Relay;
using NetSync.Transports;
using Xunit;
using Xunit.Abstractions;

namespace NetSync.Tests {
    /// <summary>Stage 19: relay server, relay transports, UDP hole punching under simulated NATs.</summary>
    public class RelayTests {
        private readonly ITestOutputHelper _output;

        public RelayTests(ITestOutputHelper output) => _output = output;

        // ------------------------------------------------------------ NAT simulations

        /// <summary>
        /// Port-restricted cone NAT: one external port for everything; a datagram gets in only
        /// from an endpoint we've already sent to. Hole punching works through it.
        /// </summary>
        private sealed class ConeNatSocket : IDatagramSocket {
            private readonly DatagramSocket _inner;
            private readonly ConcurrentDictionary<IPEndPoint, bool> _contacted = new ConcurrentDictionary<IPEndPoint, bool>();
            public int Dropped;

            public ConeNatSocket(AddressFamily family) => _inner = new DatagramSocket(family);

            public void SendTo(byte[] buffer, int offset, int count, IPEndPoint remote) {
                _contacted[remote] = true;
                _inner.SendTo(buffer, offset, count, remote);
            }

            public int ReceiveFrom(byte[] buffer, out IPEndPoint remote) {
                while (true) {
                    int received = _inner.ReceiveFrom(buffer, out remote);
                    // Empty: the socket waking its own receive before it closes (UdpSockets.Close) —
                    // that never crosses a NAT. Dropping it would leave the receive blocked, and on
                    // macOS the close waits for a blocked receive: the test would hang in teardown.
                    if (received == 0 || _contacted.ContainsKey(remote)) {
                        return received;
                    }
                    Interlocked.Increment(ref Dropped); // unsolicited: the NAT drops it
                }
            }

            public void Dispose() => _inner.Dispose();
        }

        /// <summary>Swallows outgoing punches until opened: a punching window that passes without success.</summary>
        private sealed class PunchGateSocket : IDatagramSocket {
            private readonly IDatagramSocket _inner;
            private readonly Func<bool> _open;

            public PunchGateSocket(IDatagramSocket inner, Func<bool> open) {
                _inner = inner;
                _open = open;
            }

            public void SendTo(byte[] buffer, int offset, int count, IPEndPoint remote) {
                if (buffer[offset] != RelayProtocol.Punch || _open()) {
                    _inner.SendTo(buffer, offset, count, remote);
                }
            }

            public int ReceiveFrom(byte[] buffer, out IPEndPoint remote) => _inner.ReceiveFrom(buffer, out remote);

            public void Dispose() => _inner.Dispose();
        }

        /// <summary>Observes the chosen route and can cut only the direct path after punching.</summary>
        private sealed class RouteSocket : IDatagramSocket {
            private readonly DatagramSocket _inner = new DatagramSocket(AddressFamily.InterNetwork);
            public volatile bool BlockDirect;
            public volatile bool SentDirect;
            public volatile bool ReceivedPunch;
            public volatile bool HostRegistered;
            public volatile int IntroducedAddressFamily = -1;
            public int Registrations;
            public int RelayedPackets;

            public void SendTo(byte[] buffer, int offset, int count, IPEndPoint remote) {
                if (buffer[offset] == RelayProtocol.Punch || buffer[offset] == RelayProtocol.DirectData) {
                    if (BlockDirect) {
                        return;
                    }
                    if (buffer[offset] == RelayProtocol.DirectData) {
                        SentDirect = true;
                    }
                }
                _inner.SendTo(buffer, offset, count, remote);
            }

            public int ReceiveFrom(byte[] buffer, out IPEndPoint remote) {
                int count = _inner.ReceiveFrom(buffer, out remote);
                if (count > 0) {
                    switch (buffer[0]) {
                        case RelayProtocol.Punch: ReceivedPunch = true; break;
                        case RelayProtocol.HostRegistered: HostRegistered = true; break;
                        case RelayProtocol.Introduce: IntroducedAddressFamily = buffer[5 + RelayProtocol.NonceSize]; break;
                        case RelayProtocol.ClientRegistered: Interlocked.Increment(ref Registrations); break;
                        case RelayProtocol.RelayData: Interlocked.Increment(ref RelayedPackets); break;
                    }
                }
                return count;
            }

            public void Dispose() => _inner.Dispose();
        }

        /// <summary>
        /// Symmetric NAT: a new external port for every destination, each accepting only that
        /// destination. Peers learn a mapping the other side can't reuse — punching fails.
        /// </summary>
        private sealed class SymmetricNatSocket : IDatagramSocket {
            private readonly AddressFamily _family;
            private readonly ConcurrentDictionary<IPEndPoint, DatagramSocket> _mappings = new ConcurrentDictionary<IPEndPoint, DatagramSocket>();
            private readonly BlockingCollection<(byte[] Data, IPEndPoint From)> _inbox = new BlockingCollection<(byte[], IPEndPoint)>();
            private volatile bool _disposed;

            public SymmetricNatSocket(AddressFamily family) => _family = family;

            public void SendTo(byte[] buffer, int offset, int count, IPEndPoint remote) {
                var mapping = _mappings.GetOrAdd(remote, destination => {
                    var socket = new DatagramSocket(_family);
                    new Thread(() => Pump(socket, destination)) { IsBackground = true }.Start();
                    return socket;
                });
                mapping.SendTo(buffer, offset, count, remote);
            }

            private void Pump(DatagramSocket socket, IPEndPoint destination) {
                var buffer = new byte[65536];
                try {
                    while (!_disposed) {
                        int received = socket.ReceiveFrom(buffer, out var from);
                        if (from.Equals(destination)) { // this mapping only answers its own destination
                            _inbox.Add((buffer.AsSpan(0, received).ToArray(), from));
                        }
                    }
                }
                catch (Exception) {
                    // disposed
                }
            }

            public int ReceiveFrom(byte[] buffer, out IPEndPoint remote) {
                if (_disposed) {
                    throw new ObjectDisposedException(nameof(SymmetricNatSocket));
                }
                try {
                    var (data, from) = _inbox.Take();
                    data.CopyTo(buffer, 0);
                    remote = from;
                    return data.Length;
                }
                catch (InvalidOperationException) {
                    throw new ObjectDisposedException(nameof(SymmetricNatSocket)); // completed on dispose
                }
            }

            public void Dispose() {
                _disposed = true;
                _inbox.CompleteAdding();
                foreach (var socket in _mappings.Values) {
                    socket.Dispose();
                }
            }
        }

        // ------------------------------------------------------------ harness

        private static NetConfig Config() {
            // Generous fallback window: a loaded test run must not push UDP into fallback.
            var config = new NetConfig { EventDelivery = EventDelivery.Immediate, ConnectTimeoutMs = 15000,
                                         TransportFallbackTimeoutMs = 7000, PingIntervalMs = 200 };
            config.Channels[0] = new ChannelConfig(TransportType.Tcp);
            config.Channels[1] = new ChannelConfig(TransportType.Udp, ReliabilityMode.ReliableOrdered);
            config.Channels[2] = new ChannelConfig(TransportType.Udp);
            return config;
        }

        private sealed class Setup : IDisposable {
            public NetRelayServer Relay = null!;
            public NetServer Host = null!;
            public int HostPort;
            public string RoomId = RelayRoom.NewRoomCode();
            public NetClient Client = null!;

            public void Dispose() {
                Client?.Dispose();
                Host?.Dispose();
                Relay?.Dispose();
            }
        }

        private static async Task<Setup> StartAsync(bool allowDirect, Func<AddressFamily, IDatagramSocket>? hostNat = null,
                                                    Func<AddressFamily, IDatagramSocket>? clientNat = null, KeyExchangeMode mode = KeyExchangeMode.None,
                                                    bool? clientAllowDirect = null, bool relayAllowDirect = true) {
            var setup = new Setup { Relay = new NetRelayServer { AllowDirect = relayAllowDirect } };
            int relayPort = await setup.Relay.StartAsync(0);
            var relayEndPoint = new IPEndPoint(IPAddress.Loopback, relayPort);

            var hostConfig = Config();
            Secure(hostConfig, mode);
            setup.Host = new NetServer(hostConfig);
            setup.Host.MessageReceived += (connection, channel, data) => _ = connection.SendAsync(channel, data);
            var hostRoom = new RelayRoom(setup.RoomId) { RelayEndPoint = relayEndPoint, AllowDirect = allowDirect };
            if (hostNat != null) {
                hostRoom.SocketFactory = hostNat;
            }
            setup.Host.AddListener(TransportType.Tcp, hostRoom.Tcp, 0);
            setup.Host.AddListener(TransportType.Udp, hostRoom.Udp, 0);
            setup.HostPort = await setup.Host.StartAsync(0);

            var clientConfig = Config();
            Secure(clientConfig, mode);
            var clientRoom = new RelayRoom(setup.RoomId) { AllowDirect = clientAllowDirect ?? allowDirect };
            if (clientNat != null) {
                clientRoom.SocketFactory = clientNat;
            }
            clientConfig.TransportFactories[TransportType.Tcp] = clientRoom.Tcp;
            clientConfig.TransportFactories[TransportType.Udp] = clientRoom.Udp;
            setup.Client = new NetClient(clientConfig);
            await setup.Client.ConnectAsync(relayEndPoint);
            return setup;
        }

        private static void Secure(NetConfig config, KeyExchangeMode mode) {
            if (mode == KeyExchangeMode.PresharedKey) {
                config.Encryption = new EncryptionConfig { Mode = mode, PresharedKey = System.Text.Encoding.ASCII.GetBytes("relay-tests-psk-relay-tests-psk!") };
            }
        }

        /// <summary>
        /// UDP bytes the relay forwarded while <paramref name="traffic"/> ran, once punching has had
        /// time to finish: it runs in the background, and a loaded test machine slows it down —
        /// so measure again (up to five rounds) while the result is still over the limit.
        /// </summary>
        private static async Task<long> RelayedUdpOnceDirectAsync(NetRelayServer relay, Func<Task> traffic, long limit) {
            long relayed = long.MaxValue;
            var patience = System.Diagnostics.Stopwatch.StartNew(); // by time, not rounds: punching retries by itself
            for (int round = 0; relayed >= limit && patience.ElapsedMilliseconds < 30_000; round++) {
                await Task.Delay(round == 0 ? 1500 : 1000);
                long before = relay.RelayedUdpBytes;
                await traffic();
                relayed = relay.RelayedUdpBytes - before;
            }
            return relayed;
        }

        /// <summary>Sends on every channel and waits for every echo.</summary>
        private static async Task EchoAllChannelsAsync(NetClient client, int perChannel = 20, int size = 900) {
            var received = new ConcurrentDictionary<byte, int>();
            void OnData(byte channel, ReadOnlyMemory<byte> data) => received.AddOrUpdate(channel, 1, (_, count) => count + 1);
            client.MessageReceived += OnData;
            try {
                foreach (byte channel in new byte[] { 0, 1, 2 }) {
                    for (int i = 0; i < perChannel; i++) {
                        await client.SendAsync(channel, new byte[size]);
                    }
                }
                // Channel 2 is unreliable: on loopback nothing is lost, but don't demand perfection.
                await WaitUntilAsync(() => received.GetValueOrDefault((byte)0) == perChannel &&
                                           received.GetValueOrDefault((byte)1) == perChannel &&
                                           received.GetValueOrDefault((byte)2) >= perChannel * 9 / 10);
            }
            finally {
                client.MessageReceived -= OnData;
            }
        }

        // ------------------------------------------------------------ tests

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, true)]
        public async Task Either_Peer_Can_Require_The_Relay(bool hostDirect, bool clientDirect) {
            var host = new RouteSocket();
            var client = new RouteSocket();
            using var setup = await StartAsync(hostDirect, _ => host, _ => client, clientAllowDirect: clientDirect);
            var disabled = hostDirect ? client : host;
            await WaitUntilAsync(() => disabled.ReceivedPunch);
            await EchoAllChannelsAsync(setup.Client);
            Assert.False(setup.Client.IsDegraded);
            Assert.False(disabled.SentDirect);
        }

        [Fact]
        public async Task Relay_Can_Disable_Punching_In_Both_Directions() {
            var host = new RouteSocket();
            var client = new RouteSocket();
            using var setup = await StartAsync(true, _ => host, _ => client, relayAllowDirect: false);
            await WaitUntilAsync(() => host.IntroducedAddressFamily >= 0);
            Assert.Equal(0, host.IntroducedAddressFamily);
            await EchoAllChannelsAsync(setup.Client);
            Assert.False(setup.Client.IsDegraded);
            Assert.False(client.ReceivedPunch);
            Assert.False(host.ReceivedPunch);
        }

        [Fact]
        public async Task Restarted_Udp_Host_Waits_For_The_New_Sockets_Registration() {
            using var relay = new NetRelayServer();
            var endpoint = new IPEndPoint(IPAddress.Loopback, await relay.StartAsync(0));
            RouteSocket socket = null!;
            var room = new RelayRoom("REUSE") { RelayEndPoint = endpoint, SocketFactory = _ => socket = new RouteSocket() };
            using var host = room.Udp.CreateServer(new TransportSettings());
            await host.StartAsync(0);
            var original = socket;
            Assert.True(original.HostRegistered);
            await host.StopAsync();
            await WaitUntilAsync(() => relay.RoomCount == 0);
            await host.StartAsync(0);
            Assert.NotSame(original, socket);
            Assert.True(socket.HostRegistered);
        }

        [Fact]
        public async Task Reusing_A_Room_Does_Not_Revive_Its_Previous_Reconnect_Loop() {
            using var first = new NetRelayServer();
            using var second = new NetRelayServer();
            var endpoint = new IPEndPoint(IPAddress.Loopback, await first.StartAsync(0));
            var next = new IPEndPoint(IPAddress.Loopback, await second.StartAsync(0));
            var room = new RelayRoom("RESTORE") { RelayEndPoint = endpoint };
            var session = await room.AcquireHostSessionAsync(NullNetLogger.Instance, default);
            var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            session.OnClosed(() => closed.TrySetResult(true));
            session.StartReceiving();
            first.Stop();
            await WithTimeout(closed.Task);

            // A second transport is waiting for the replacement when both transports stop.
            var pending = room.AcquireHostSessionAsync(NullNetLogger.Instance, default);
            room.ReleaseHostSession();
            room.ReleaseHostSession();
            room.RelayEndPoint = next;
            var current = await room.AcquireHostSessionAsync(NullNetLogger.Instance, default);
            try {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.False(current.IsClosed);
                Assert.Equal(1, second.RoomCount);
            }
            finally {
                room.ReleaseHostSession();
            }
        }

        [Fact]
        public async Task Direct_Udp_Refreshes_Registration_And_Can_Fall_Back_To_Relay() {
            var host = new RouteSocket();
            var client = new RouteSocket();
            using var setup = await StartAsync(true, _ => host, _ => client);
            await WaitUntilAsync(() => host.SentDirect && client.SentDirect);
            int registrations = Volatile.Read(ref client.Registrations);
            // Wait for a refresh after punching, not a retry during the initial registration.
            await WaitUntilAsync(() => Volatile.Read(ref client.Registrations) > registrations);
            host.BlockDirect = client.BlockDirect = true;
            int atHost = Volatile.Read(ref host.RelayedPackets);
            int atClient = Volatile.Read(ref client.RelayedPackets);
            await WaitUntilAsync(() => Volatile.Read(ref host.RelayedPackets) > atHost &&
                                       Volatile.Read(ref client.RelayedPackets) > atClient);
            await EchoAllChannelsAsync(setup.Client);
            Assert.False(setup.Client.IsDegraded);
        }

        [Fact]
        public async Task Reusing_A_Udp_Endpoint_Replaces_Only_Its_Old_Registration() {
            using var relay = new NetRelayServer { MaxClientsPerRoom = 1, AllowDirect = false };
            var endpoint = new IPEndPoint(IPAddress.Loopback, await relay.StartAsync(0));
            using var first = new RelayRoom("A") { RelayEndPoint = endpoint, AllowDirect = false }.Udp.CreateServer(new TransportSettings());
            using var second = new RelayRoom("B") { RelayEndPoint = endpoint, AllowDirect = false }.Udp.CreateServer(new TransportSettings());
            await first.StartAsync(0);
            await second.StartAsync(0);
            using var client = new UdpClient(AddressFamily.InterNetwork);
            client.Connect(endpoint);

            async Task<uint> Register(string roomId, byte nonce) {
                var room = RelayProtocol.EncodeRoom(roomId);
                var packet = new byte[2 + room.Length + RelayProtocol.NonceSize];
                packet[0] = RelayProtocol.ClientRegister;
                packet[1] = RelayProtocol.Version;
                room.CopyTo(packet, 2);
                packet[^1] = nonce;
                var reply = await TestUdp.RequestAsync(client, packet);
                Assert.Equal(RelayProtocol.ClientRegistered, reply.Buffer[0]);
                return BinaryPrimitives.ReadUInt32BigEndian(reply.Buffer.AsSpan(1));
            }

            uint original = await Register("A", 1);
            Assert.Equal(original, await Register("A", 1)); // same nonce retries in a full room
            Assert.NotEqual(original, await Register("A", 2)); // reconnect with a fresh nonce
            uint moved = await Register("B", 3);
            await first.StopAsync();
            await WaitUntilAsync(() => relay.RoomCount == 1);
            Assert.Equal(moved, await Register("B", 3)); // closing A must leave B's mapping intact
        }

        [Fact]
        public async Task Peer_Close_Follows_All_Data_Already_Queued_For_The_Host() {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            using var relay = new NetRelayServer();
            int port = await relay.StartAsync(0);
            byte[] hello = RelayProtocol.EncodeHello("DRAIN", null);
            using var host = new TcpClient { ReceiveBufferSize = 64 * 1024 };
            await host.ConnectAsync(IPAddress.Loopback, port, ct);
            using var frames = new FramedConnection(host, NullNetLogger.Instance);
            await host.GetStream().WriteAsync(RelayProtocol.Frame(RelayProtocol.HostHello, hello), ct);
            Assert.Equal(RelayProtocol.HostWelcome, (await frames.ReadOneAsync(1024, ct)).Kind);

            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, port, ct);
            var stream = client.GetStream();
            await stream.WriteAsync(RelayProtocol.Frame(RelayProtocol.ClientHello, hello), ct);
            var welcome = new byte[RelayProtocol.FrameHeaderSize];
            await stream.ReadExactlyAsync(welcome, ct);
            Assert.Equal(RelayProtocol.ClientWelcome, welcome[0]);
            Assert.Equal(RelayProtocol.PeerOpen, (await frames.ReadOneAsync(1024, ct)).Kind);

            // Hold the host reader until the relay has processed EOF and queued PeerClose.
            // The burst exceeds the socket buffers, leaving PeerData in the send queue.
            const int count = 128;
            var data = RelayProtocol.Frame(RelayProtocol.Data, new byte[64 * 1024]);
            for (int i = 0; i < count; i++) {
                await stream.WriteAsync(data, ct);
            }
            client.Client.Shutdown(SocketShutdown.Send);
            Assert.Equal(0, await stream.ReadAsync(welcome, ct));
            for (int i = 0; i < count; i++) {
                Assert.Equal(RelayProtocol.PeerData, (await frames.ReadOneAsync(RelayProtocol.MaxFrameBody, ct)).Kind);
            }
            Assert.Equal(RelayProtocol.PeerClose, (await frames.ReadOneAsync(1024, ct)).Kind);
        }

        [Fact]
        public async Task Peer_Close_Waits_For_Space_In_A_Full_Queue() {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            var ct = timeout.Token;
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            using var sender = new TcpClient { SendBufferSize = 64 * 1024 };
            await sender.ConnectAsync((IPEndPoint)listener.LocalEndpoint, ct);
            using var receiver = await listener.AcceptTcpClientAsync(ct);
            using var writer = new FramedConnection(sender, NullNetLogger.Instance, maxQueuedJobs: 1);
            using var reader = new FramedConnection(receiver, NullNetLogger.Instance);
            var data = new byte[64 * 1024];
            var id = new byte[] { 0, 0, 0, 1 };
            int queued = 0;
            while (queued < 128 && writer.TrySend(RelayProtocol.PeerData, id, data)) {
                queued++;
            }
            Assert.InRange(queued, 1, 127);
            var closing = writer.SendPeerCloseAsync(id, ct);
            for (int i = 0; i < queued; i++) {
                Assert.Equal(RelayProtocol.PeerData, (await reader.ReadOneAsync(RelayProtocol.MaxFrameBody, ct)).Kind);
            }
            await closing;
            var close = await reader.ReadOneAsync(1024, ct);
            Assert.Equal(RelayProtocol.PeerClose, close.Kind);
            Assert.Equal(id, close.Body);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Concurrent_Joins_Respect_The_Last_Room_Or_Client_Slot(bool hosting) {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            var ct = timeout.Token;
            using var relay = new NetRelayServer { MaxRooms = 1, MaxClientsPerRoom = 1 };
            var endpoint = new IPEndPoint(IPAddress.Loopback, await relay.StartAsync(0));
            using var owner = hosting ? null : await RelayHostSession.ConnectAsync(endpoint, "ONLY", null, NullNetLogger.Instance, ct);
            var sockets = Enumerable.Range(0, 12).Select(_ => new TcpClient()).ToArray();
            try {
                await Task.WhenAll(sockets.Select(client => client.ConnectAsync(endpoint, ct).AsTask()));
                var replies = await Task.WhenAll(sockets.Select(async (client, i) => {
                    var stream = client.GetStream();
                    var hello = RelayProtocol.EncodeHello(hosting ? $"ROOM{i}" : "ONLY", null);
                    await stream.WriteAsync(RelayProtocol.Frame(hosting ? RelayProtocol.HostHello : RelayProtocol.ClientHello, hello), ct);
                    var header = new byte[RelayProtocol.FrameHeaderSize];
                    await stream.ReadExactlyAsync(header, ct);
                    return header[0];
                }));
                Assert.Single(replies, kind => kind == (hosting ? RelayProtocol.HostWelcome : RelayProtocol.ClientWelcome));
                Assert.Equal(sockets.Length - 1, replies.Count(kind => kind == RelayProtocol.Refused));
                Assert.Equal(1, relay.RoomCount);
            }
            finally {
                foreach (var socket in sockets) {
                    socket.Dispose();
                }
            }
        }

        [Fact]
        public async Task Relay_Carries_Every_Channel_And_The_Host_Still_Serves_Lan_Clients() {
            using var setup = await StartAsync(allowDirect: false);
            Assert.False(setup.Client.IsDegraded);
            await EchoAllChannelsAsync(setup.Client);
            Assert.True(setup.Relay.RelayedTcpBytes > 0);
            Assert.True(setup.Relay.RelayedUdpBytes > 0);

            // The same server keeps accepting direct (LAN) clients on its own port.
            using var lan = new NetClient(Config());
            await lan.ConnectAsync("127.0.0.1", setup.HostPort);
            await EchoAllChannelsAsync(lan);
            Assert.Equal(2, setup.Host.ConnectionCount);
        }

        [Fact]
        public async Task Hole_Punching_Takes_Udp_Off_The_Relay_Behind_Cone_Nats() {
            using var setup = await StartAsync(allowDirect: true,
                                               hostNat: family => new ConeNatSocket(family),
                                               clientNat: family => new ConeNatSocket(family));
            long relayed = await RelayedUdpOnceDirectAsync(setup.Relay, () => EchoAllChannelsAsync(setup.Client, perChannel: 100, size: 1000), limit: 20_000);
            _output.WriteLine($"UDP bytes through the relay during 200 KB of UDP echo: {relayed}");
            Assert.True(relayed < 20_000, $"{relayed} UDP bytes still went through the relay");
        }

        [Fact]
        public async Task Punching_Retries_After_A_Window_That_Failed() {
            int open = 0;
            bool IsOpen() => Volatile.Read(ref open) == 1;
            using var setup = await StartAsync(allowDirect: true,
                                               hostNat: family => new PunchGateSocket(new ConeNatSocket(family), IsOpen),
                                               clientNat: family => new PunchGateSocket(new ConeNatSocket(family), IsOpen));
            await Task.Delay(3500); // the first windows of both sides are over
            Volatile.Write(ref open, 1);
            long relayed = await RelayedUdpOnceDirectAsync(setup.Relay, () => EchoAllChannelsAsync(setup.Client, perChannel: 100, size: 1000), limit: 20_000);
            Assert.True(relayed < 20_000, $"{relayed} UDP bytes still went through the relay");
        }

        [Fact]
        public async Task Symmetric_Nats_Fall_Back_To_The_Relay() {
            using var setup = await StartAsync(allowDirect: true,
                                               hostNat: family => new SymmetricNatSocket(family),
                                               clientNat: family => new SymmetricNatSocket(family));
            await Task.Delay(1500);
            long before = setup.Relay.RelayedUdpBytes;
            await EchoAllChannelsAsync(setup.Client, perChannel: 100, size: 1000);
            long relayed = setup.Relay.RelayedUdpBytes - before;
            _output.WriteLine($"UDP bytes through the relay: {relayed}");
            Assert.True(relayed > 300_000, "punching can't work through two symmetric NATs: traffic must stay on the relay");
        }

        [Fact]
        public async Task Encrypted_Connections_Work_End_To_End_Through_The_Relay() {
            using var setup = await StartAsync(allowDirect: true, mode: KeyExchangeMode.PresharedKey);
            await EchoAllChannelsAsync(setup.Client);
            Assert.NotEqual(CipherSuite.None, setup.Client.CipherSuite);
        }

        [Fact]
        public async Task Kicks_And_Host_Shutdown_Reach_Relayed_Clients() {
            using var setup = await StartAsync(allowDirect: false);
            var reason = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            setup.Client.Disconnected += r => reason.TrySetResult(r);
            await Assert.Single(setup.Host.Connections).DisconnectAsync();
            Assert.Equal(DisconnectReason.Kicked, await WithTimeout(reason.Task));
        }

        [Fact]
        public async Task A_Relay_With_An_Access_Key_Only_Lets_Its_Own_Hosts_Open_Rooms() {
            using var relay = new NetRelayServer { AccessKey = "only-my-game" };
            var relayEndPoint = new IPEndPoint(IPAddress.Loopback, await relay.StartAsync(0));

            using var stranger = new NetServer(Config());
            var strangerRoom = new RelayRoom("ROOM-A") { RelayEndPoint = relayEndPoint };
            stranger.AddListener(TransportType.Tcp, strangerRoom.Tcp, 0);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => stranger.StartAsync(0));
            Assert.Contains("access key", ex.Message);
            Assert.Equal(0, relay.RoomCount);

            using var host = new NetServer(Config());
            host.MessageReceived += (connection, channel, data) => _ = connection.SendAsync(channel, data);
            var hostRoom = new RelayRoom("ROOM-A") { RelayEndPoint = relayEndPoint, AccessKey = "only-my-game", AllowDirect = false };
            host.AddListener(TransportType.Tcp, hostRoom.Tcp, 0);
            host.AddListener(TransportType.Udp, hostRoom.Udp, 0);
            await host.StartAsync(0);
            Assert.Equal(1, relay.RoomCount);

            // Clients need the room code, not the key.
            var clientConfig = Config();
            var clientRoom = new RelayRoom("ROOM-A") { AllowDirect = false };
            clientConfig.TransportFactories[TransportType.Tcp] = clientRoom.Tcp;
            clientConfig.TransportFactories[TransportType.Udp] = clientRoom.Udp;
            using var client = new NetClient(clientConfig);
            await client.ConnectAsync(relayEndPoint);
            await EchoAllChannelsAsync(client);
        }

        [Fact]
        public async Task A_Relay_Refuses_Another_Protocol_Version_With_A_Reason() {
            using var relay = new NetRelayServer();
            int port = await relay.StartAsync(0);
            using var raw = new TcpClient();
            await raw.ConnectAsync(IPAddress.Loopback, port);
            var hello = RelayProtocol.EncodeHello("ROOM-B", null);
            hello[0] = 99; // a version from the future
            await raw.GetStream().WriteAsync(RelayProtocol.Frame(RelayProtocol.HostHello, hello));

            var header = new byte[RelayProtocol.FrameHeaderSize];
            await raw.GetStream().ReadExactlyAsync(header);
            Assert.Equal(RelayProtocol.Refused, header[0]);
            var body = new byte[System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1))];
            await raw.GetStream().ReadExactlyAsync(body);
            Assert.Contains("version 99", System.Text.Encoding.UTF8.GetString(body));
            Assert.Equal(0, relay.RoomCount);
        }

        [Fact]
        public async Task Unknown_Rooms_And_Taken_Rooms_Are_Refused() {
            using var relay = new NetRelayServer();
            int port = await relay.StartAsync(0);
            var relayEndPoint = new IPEndPoint(IPAddress.Loopback, port);

            var config = Config();
            var nowhere = new RelayRoom("NO-SUCH-ROOM");
            config.TransportFactories[TransportType.Tcp] = nowhere.Tcp;
            config.TransportFactories[TransportType.Udp] = nowhere.Udp;
            using var client = new NetClient(config);
            await Assert.ThrowsAnyAsync<Exception>(() => client.ConnectAsync(relayEndPoint));

            using var first = new NetServer(Config());
            var room = new RelayRoom("TAKEN") { RelayEndPoint = relayEndPoint };
            first.AddListener(TransportType.Tcp, room.Tcp, 0);
            first.AddListener(TransportType.Udp, room.Udp, 0);
            await first.StartAsync(0);
            Assert.Equal(1, relay.RoomCount);

            using var second = new NetServer(Config());
            var same = new RelayRoom("TAKEN") { RelayEndPoint = relayEndPoint };
            second.AddListener(TransportType.Tcp, same.Tcp, 0);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => second.StartAsync(0));
            Assert.Contains("taken", ex.Message);
        }

        [Fact]
        public async Task Udp_Only_Configuration_Takes_All_Traffic_Off_The_Relay() {
            // The stream slot can't be hole-punched; a config without TCP channels has none.
            static NetConfig UdpOnly() {
                var config = new NetConfig { EventDelivery = EventDelivery.Immediate, ConnectTimeoutMs = 15000, PingIntervalMs = 200 };
                config.Channels[0] = new ChannelConfig(TransportType.Udp, ReliabilityMode.ReliableOrdered);
                config.Channels[1] = new ChannelConfig(TransportType.Udp);
                return config;
            }
            using var relay = new NetRelayServer();
            var relayEndPoint = new IPEndPoint(IPAddress.Loopback, await relay.StartAsync(0));
            string roomId = RelayRoom.NewRoomCode();

            using var host = new NetServer(UdpOnly());
            host.MessageReceived += (connection, channel, data) => _ = connection.SendAsync(channel, data);
            var hostRoom = new RelayRoom(roomId) { RelayEndPoint = relayEndPoint, SocketFactory = family => new ConeNatSocket(family) };
            host.AddListener(TransportType.Udp, hostRoom.Udp, 0);
            await host.StartAsync(0);

            var clientConfig = UdpOnly();
            var clientRoom = new RelayRoom(roomId) { SocketFactory = family => new ConeNatSocket(family) };
            clientConfig.TransportFactories[TransportType.Udp] = clientRoom.Udp;
            using var client = new NetClient(clientConfig);
            await client.ConnectAsync(relayEndPoint);

            int echoed = 0;
            client.MessageReceived += (channel, data) => Interlocked.Increment(ref echoed);
            long relayed = await RelayedUdpOnceDirectAsync(relay, async () => {
                int target = Volatile.Read(ref echoed) + 100;
                for (int i = 0; i < 100; i++) {
                    await client.SendAsync(0, new byte[1000]);
                }
                await WaitUntilAsync(() => Volatile.Read(ref echoed) >= target);
            }, limit: 10_000);
            _output.WriteLine($"through the relay: {relayed} UDP B, {relay.RelayedTcpBytes} TCP B");
            Assert.Equal(0, relay.RelayedTcpBytes);
            Assert.True(relayed < 10_000, "UDP should flow on the direct path");
        }

        [Fact]
        public async Task Host_Gets_Back_Onto_A_Restarted_Relay_By_Itself() {
            var setup = await StartAsync(allowDirect: true);
            try {
                await EchoAllChannelsAsync(setup.Client);
                var lost = new TaskCompletionSource<DisconnectReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                setup.Client.Disconnected += reason => lost.TrySetResult(reason);

                int port = setup.Relay.Port;
                setup.Relay.Dispose();
                await WithTimeout(lost.Task); // relayed clients notice the relay is gone
                setup.Relay = await StartRelayOnAsync(port);

                // No action on the host: its room comes back, and new clients get through on every channel.
                var config = Config();
                var room = new RelayRoom(setup.RoomId);
                config.TransportFactories[TransportType.Tcp] = room.Tcp;
                config.TransportFactories[TransportType.Udp] = room.Udp;
                using var client = new NetClient(config);
                await WaitUntilAsync(() => setup.Relay.RoomCount == 1);
                await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port));
                await EchoAllChannelsAsync(client);
            }
            finally {
                setup.Dispose();
            }
        }

        /// <summary>Restarts a relay on a fixed port (the OS may need a moment to release it).</summary>
        private static async Task<NetRelayServer> StartRelayOnAsync(int port) {
            for (int attempt = 0; ; attempt++) {
                var relay = new NetRelayServer();
                try {
                    await relay.StartAsync(port);
                    return relay;
                }
                catch (SocketException) when (attempt < 50) {
                    relay.Dispose();
                    await Task.Delay(100);
                }
            }
        }

        [Fact]
        public void Room_Codes_Are_Readable() {
            var code = RelayRoom.NewRoomCode();
            Assert.Equal(6, code.Length);
            Assert.DoesNotContain(code, c => "01OI".Contains(c));
        }

        private static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 15_000) {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!condition()) {
                if (DateTime.UtcNow > deadline) {
                    throw new TimeoutException("Condition not met in time");
                }
                await Task.Delay(10);
            }
        }

        private static async Task<T> WithTimeout<T>(Task<T> task, int timeoutMs = 10_000) {
            Assert.Same(task, await Task.WhenAny(task, Task.Delay(timeoutMs)));
            return await task;
        }
    }
}
