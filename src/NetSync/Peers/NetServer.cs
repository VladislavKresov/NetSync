using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using NetSync.Diagnostics;
using NetSync.Internal;
using NetSync.Pipeline.Reliability;
using NetSync.Pipeline.Security;
using NetSync.Transports;
using NetSync.Transports.Udp;

namespace NetSync.Peers {
    /// <summary>
    /// High-level server: runs one server transport per transport type used by the
    /// channel table, groups links arriving with the same session token into logical
    /// <see cref="NetConnection"/>s and routes channel data.
    ///
    /// Opening a connection takes two steps: the handshake (Hello/Welcome on every link:
    /// keys, cipher suite, server identity), then Join — the client's connect data, which
    /// the application may vet in <see cref="ConnectionApprover"/>. Only then does
    /// <see cref="ConnectionOpened"/> fire.
    /// </summary>
    public sealed partial class NetServer : IDisposable, IDataEventSink {
        /// <summary>Connections still in the handshake/join phase, at most (cheap insurance against floods).</summary>
        public const int MaxPendingConnections = 1024;

        private const int CookieEpochMs = 30_000;
        private const int RejectFlushDelayMs = 250;

        private readonly Dictionary<byte, ChannelConfig> _channels;
        private readonly List<TransportType> _transportTypes;
        private readonly NetConfig _config;
        private readonly TransportSettings _settings;
        private readonly uint _configHash;
        private readonly bool _hasReliableUdp;
        private readonly INetLogger _logger;
        private readonly EventDispatcher _dispatcher;
        private readonly byte[] _cookieKey = new byte[32];
        private readonly object _createLock = new object();
        // Every running transport: one primary per slot (the shared port) plus AddListener extras.
        private readonly List<(TransportType Slot, IServerTransport Transport)> _transports = new List<(TransportType, IServerTransport)>();
        private readonly List<NetListener> _extraListeners = new List<NetListener>();
        private readonly ConcurrentDictionary<long, NetConnection> _connectionsByToken = new ConcurrentDictionary<long, NetConnection>();
        private readonly ConcurrentDictionary<long, NetConnection> _connections = new ConcurrentDictionary<long, NetConnection>();
        private readonly ConcurrentDictionary<TransportPeer, (TransportType Type, long DeadlineMs)> _pendingPeers = new ConcurrentDictionary<TransportPeer, (TransportType, long)>();
        private CancellationTokenSource? _cts;
        private long _nextConnectionId;
        private int _slotsTaken; // MaxConnections accounting: open connections plus approvals in flight
        private readonly object _lifecycle = new object();
        private (CancellationTokenSource Cancel, TaskCompletionSource<bool> Done)? _startup;
        private Task? _stopping;
        private static readonly AsyncLocal<Task?> StopContext = new AsyncLocal<Task?>();
        private int _running; // 0 stopped, 1 starting or running, 2 stopping
        private double _startedAtMs = NetTime.PreciseMs;

        public int Port { get; private set; }
        public bool IsRunning => Volatile.Read(ref _running) == 1;

        /// <summary>
        /// The server's clock: milliseconds since <see cref="StartAsync(int, CancellationToken)"/>, monotonic. Clients see
        /// the same timeline through <see cref="NetClient.ServerTimeMs"/> — stamp snapshots,
        /// schedule events or interpolate against it.
        /// </summary>
        public double TimeMs => NetTime.PreciseMs - _startedAtMs;
        public int ConnectionCount => _connections.Count;

        /// <summary>Snapshot of the currently open connections.</summary>
        public IReadOnlyCollection<NetConnection> Connections => new List<NetConnection>(_connections.Values);

        /// <summary>
        /// Optional gatekeeper: decides whether a client that completed the handshake may
        /// join, based on its connect data (login token, version…). Null = everyone joins
        /// (up to <see cref="NetConfig.MaxConnections"/>).
        /// </summary>
        public ConnectionApprover? ConnectionApprover { get; set; }

        /// <summary>
        /// Answers connectionless queries sent with <see cref="Discovery.NetQuery.QueryAsync"/> to the
        /// server's UDP port — for server browsers: name, map, player count, ping. Runs on the
        /// UDP receive thread for anyone on the internet: keep it fast and side-effect free.
        /// The reply may not be longer than the query (clients pad it); null = no reply.
        /// </summary>
        public Func<System.Net.IPEndPoint, ReadOnlyMemory<byte>, byte[]?>? QueryHandler { get; set; }

        public event Action<NetConnection>? ConnectionOpened;
        public event Action<NetConnection, DisconnectReason>? ConnectionClosed;

        /// <summary>
        /// Application data, zero-copy: (connection, channel, data). The data is valid only
        /// until the handler returns — see <see cref="NetConnectionDataHandler"/>. The
        /// allocation-free way to receive; prefer it on hot paths.
        /// </summary>
        public event NetConnectionDataHandler? MessageReceived;

        /// <summary>
        /// Application data as an owned array: (connection, channel, payload). Each message
        /// is copied into a new array — use <see cref="MessageReceived"/> on hot paths.
        /// </summary>
        public event Action<NetConnection, byte, byte[]>? DataReceived;

        public NetServer(NetConfig config) {
            _config = config ?? throw new ArgumentNullException(nameof(config));
            _logger = config.Logger;
            _channels = config.BuildChannelTable();
            config.ValidateLimits();
            config.ValidateSecurity(_channels);
            _transportTypes = config.BuildTransportList(_channels);
            _settings = config.BuildTransportSettings();
            _configHash = config.ComputeConfigHash(_channels);
            _hasReliableUdp = NetConfig.HasReliableUdpChannels(_channels);
            _dispatcher = new EventDispatcher(config.EventDelivery, _logger, config.MaxPendingEvents, sink: this);
            RandomNumberGenerator.Fill(_cookieKey);
        }

        /// <summary>
        /// Accept clients on another transport too — e.g. WebSockets for browsers next to plain
        /// TCP for native clients, both feeding the same connections, channels and events.
        /// Call before <see cref="StartAsync(int, CancellationToken)"/>. The listener's <see cref="NetListener.Port"/>
        /// is filled in once the server runs.
        /// </summary>
        /// <param name="slot">Which slot it serves (a WebSocket transport serves <see cref="TransportType.Tcp"/>).</param>
        /// <param name="factory">The transport implementation.</param>
        /// <param name="port">Its own port; 0 = any free port.</param>
        public NetListener AddListener(TransportType slot, ITransportFactory factory, int port) {
            if (factory == null) {
                throw new ArgumentNullException(nameof(factory));
            }
            lock (_lifecycle) {
                if (_running != 0) {
                    throw new InvalidOperationException("Add listeners before StartAsync");
                }
                if (!_transportTypes.Contains(slot)) {
                    throw new ArgumentException($"The channel table doesn't use the {slot} slot", nameof(slot));
                }
                var listener = new NetListener(slot, factory, port);
                _extraListeners.Add(listener);
                return listener;
            }
        }

        /// <summary>
        /// Starts listening on <paramref name="port"/> for every configured transport.
        /// Pass 0 to let the OS pick one port shared by all transports. Returns the bound port.
        /// Listeners added with <see cref="AddListener"/> start on their own ports.
        /// </summary>
        public Task<int> StartAsync(int port, CancellationToken ct = default) => StartCoreAsync(_config.BindAddress, port, ct);

        /// <summary>
        /// Starts listening on one local <paramref name="address"/> only — <see cref="System.Net.IPAddress.Loopback"/>
        /// for a server only this machine can reach (no firewall prompt), or one adapter's address
        /// (LAN, VPN). Otherwise as <see cref="StartAsync(int, CancellationToken)"/>. Returns the bound port.
        /// </summary>
        public Task<int> StartAsync(System.Net.IPAddress address, int port, CancellationToken ct = default) {
            return StartCoreAsync(address ?? throw new ArgumentNullException(nameof(address)), port, ct);
        }

        /// <summary>
        /// The port picked for one protocol is taken (or reserved) for the other: worth another pick.
        /// Anything else (an address that isn't this machine's) fails at once.
        /// </summary>
        internal static bool IsPortConflict(SocketException ex) =>
            ex.SocketErrorCode == SocketError.AddressAlreadyInUse || ex.SocketErrorCode == SocketError.AccessDenied;

        private async Task<int> StartCoreAsync(System.Net.IPAddress? address, int port, CancellationToken ct) {
            using var startup = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_lifecycle) {
                if (_running != 0) {
                    throw new InvalidOperationException("Server already running or stopping");
                }
                _settings.BindAddress = address;
                _startup = (startup, done);
                Volatile.Write(ref _running, 1);
            }
            ct = startup.Token;
            bool started = false;
            try {
                ct.ThrowIfCancellationRequested();
                // One port number for every transport. With port 0 one of them lets the OS pick and
                // the others follow — but a port free for TCP can be taken or reserved for UDP (Windows
                // reserves whole UDP ranges for Hyper-V and similar). So the picking side alternates:
                // the OS only hands out ports usable for the protocol that asks.
                const int maxAttempts = 100;
                for (int attempt = 0; ; attempt++) {
                    _transports.Clear();
                    foreach (var type in _transportTypes) {
                        _transports.Add((type, CreateServerTransport(type, _config.GetTransportFactory(type))));
                    }
                    try {
                        int boundPort = port;
                        bool reversed = port == 0 && attempt % 2 == 1;
                        for (int i = 0; i < _transports.Count; i++) {
                            var transport = _transports[reversed ? _transports.Count - 1 - i : i].Transport;
                            boundPort = await transport.StartAsync(boundPort, ct).ConfigureAwait(false);
                            ct.ThrowIfCancellationRequested();
                        }
                        Port = boundPort;
                        break;
                    }
                    catch (SocketException ex) when (port == 0 && _transportTypes.Count > 1 && attempt < maxAttempts && IsPortConflict(ex)) {
                        // The port picked for one transport is taken for another: pick again.
                        await StopTransportsAsync().ConfigureAwait(false);
                    }
                }

                foreach (var listener in _extraListeners) {
                    var factory = _config.Simulation == null
                        ? listener.Factory
                        : new Transports.Simulation.SimulatedTransportFactory(listener.Factory, _config.Simulation, listener.Slot == TransportType.Udp);
                    var transport = CreateServerTransport(listener.Slot, factory);
                    _transports.Add((listener.Slot, transport));
                    listener.Port = await transport.StartAsync(listener.RequestedPort, ct).ConfigureAwait(false);
                    ct.ThrowIfCancellationRequested();
                }

                _startedAtMs = NetTime.PreciseMs;
                _cts = new CancellationTokenSource();
                var lifetime = _cts.Token;
                _ = Task.Run(() => MaintenanceLoopAsync(lifetime));
                started = true;
                _logger.Info($"NetServer listening on port {Port} ({string.Join("+", _transportTypes)})" +
                             (_extraListeners.Count > 0 ? $", plus {string.Join(", ", _extraListeners)}" : ""));
                return Port;
            }
            finally {
                if (!started) {
                    await StopTransportsAsync().ConfigureAwait(false);
                    ResetListenerState();
                }
                lock (_lifecycle) {
                    _startup = null;
                    if (!started) {
                        _pendingPeers.Clear();
                        if (_running == 1) {
                            Volatile.Write(ref _running, 0);
                        }
                    }
                }
                done.TrySetResult(true);
            }
        }

        private IServerTransport CreateServerTransport(TransportType type, ITransportFactory factory) {
            var transport = factory.CreateServer(_settings);
            var core = Unwrap(transport);
            // Trust mode: pre-handshake peers get tiny message limits, no keepalive, and
            // (UDP) a cap on how many may exist at once.
            if (core is ITrustAwareServerTransport trustAware) {
                trustAware.RequireTrust = true;
            }
            transport.PeerConnected += peer => {
                peer.Owner ??= transport;
                OnPeerConnected(type, peer);
            };
            transport.PeerDisconnected += (peer, reason) => OnPeerDisconnected(peer, reason);
            // Zero-copy hook on our own transports (buffer valid only during the call —
            // HandleTransportData copies what it keeps).
            if (transport is IPooledReceiveServerTransport pooled) {
                pooled.PooledReceive = (peer, buffer, offset, count) => {
                    peer.Owner ??= transport;
                    HandleTransportData(type, peer, buffer, offset, count);
                };
            }
            else {
                transport.DataReceived += (peer, data) => {
                    peer.Owner ??= transport;
                    HandleTransportData(type, peer, data, 0, data.Length);
                };
            }
            if (transport is IDatagramBoundaryServerTransport bounded) {
                bounded.DatagramCompleted = peer => (peer.PeerLayerState as NetConnection)?.Reliable?.FlushAcks();
            }
            if (core is UdpServerTransport queryable) {
                queryable.QueryHandler = (endPoint, request) => QueryHandler?.Invoke(endPoint, request);
            }
            return transport;
        }

        /// <summary>The real transport behind wrappers such as the network simulator.</summary>
        private static IServerTransport Unwrap(IServerTransport transport) {
            while (transport is Transports.Simulation.IWrappedServerTransport wrapped) {
                transport = wrapped.Inner;
            }
            return transport;
        }

        private void OnPeerConnected(TransportType type, TransportPeer peer) {
            // Not a NetSync connection yet — only a transport link. It has until the
            // deadline to say Hello, then the maintenance loop evicts it.
            lock (_lifecycle) {
                if (_running == 1) {
                    _pendingPeers[peer] = (type, NetTime.NowMs + _config.ConnectTimeoutMs);
                }
            }
        }

        private void OnPeerDisconnected(TransportPeer peer, DisconnectReason reason) {
            _pendingPeers.TryRemove(peer, out _);
            if (peer.PeerLayerState is NetConnection connection) {
                if (connection.Links.TryGetValue(TransportType.Udp, out var udpPeer) && ReferenceEquals(udpPeer, peer)) {
                    OnUdpPathLost(connection, reason);
                    return;
                }
                CloseConnection(connection, reason, notifyLinks: true);
            }
        }

        /// <summary>The client's UDP path stopped working: move its channels to TCP if possible, otherwise close.</summary>
        private void OnUdpPathLost(NetConnection connection, DisconnectReason reason) {
            if (!TryMoveUdpToTcp(connection, notifyClient: true)) {
                CloseConnection(connection, reason, notifyLinks: true);
            }
        }

        /// <summary>
        /// UDP lost mid-session: carry the connection's UDP channels over TCP instead of closing it
        /// (see <see cref="UdpHandover"/>). False when that isn't possible or allowed: the caller closes.
        /// </summary>
        private bool TryMoveUdpToTcp(NetConnection connection, bool notifyClient) {
            if (Volatile.Read(ref connection.Closed) == 1 || Volatile.Read(ref connection.Announced) == 0 ||
                (connection.Features & PeerProtocol.FeatureLiveDegrade) == 0 || _config.RequireAllTransports ||
                connection.IsDegraded && !connection.Handover.HasStarted || !connection.Links.ContainsKey(TransportType.Tcp)) {
                return false;
            }
            if (!connection.Handover.TryBegin()) {
                return true; // already moving (the client's Degrade and ours crossed)
            }
            Volatile.Write(ref connection.Degraded, 1);
            if (notifyClient) {
                _ = SafeSendAsync(connection, TransportType.Tcp, PeerProtocol.EncodeDegrade());
            }
            connection.Handover.MoveReliableToTcp(connection.Reliable);
            if (connection.Links.TryRemove(TransportType.Udp, out var udpPeer)) {
                udpPeer.PeerLayerState = null; // its disconnect no longer concerns the connection
                udpPeer.Owner?.DisconnectPeer(udpPeer);
            }
            _logger.Warning($"{connection}: UDP stopped working; its channels continue over TCP");
            _ = FinishUdpHandoverAsync(connection);
            return true;
        }

        private async Task FinishUdpHandoverAsync(NetConnection connection) {
            try {
                int timeoutMs = Math.Max(_config.PingTimeoutMs, 5000);
                if (!await connection.Handover.FinishAsync(connection.Reliable, timeoutMs, CancellationToken.None).ConfigureAwait(false)) {
                    _logger.Warning($"{connection}: moving the UDP channels to TCP did not finish within {timeoutMs} ms; disconnecting");
                    CloseConnection(connection, DisconnectReason.Timeout, notifyLinks: true);
                }
            }
            catch (ObjectDisposedException) { }
        }

        // buffer may be a pooled/transport-owned array: valid only during this call,
        // so anything kept (the payload) is copied here — exactly once per packet.
        private void HandleTransportData(TransportType type, TransportPeer peer, byte[] buffer, int offset, int count) {
            if (count == 0) {
                return;
            }

            if (_config.Encryption.Mode != KeyExchangeMode.None && buffer[offset] != PeerProtocol.MsgHello) {
                // Encrypted connection: after the handshake only authenticated envelopes count.
                if (buffer[offset] != PeerProtocol.MsgSecure ||
                    peer.PeerLayerState is not NetConnection secured ||
                    secured.Security[(int)type] is not { } security) {
                    return; // unauthenticated: drop silently
                }
                var result = security.Unwrap(buffer, offset, count, out offset, out count);
                if (result != LinkSecurity.UnwrapResult.Ok) {
                    if (result == LinkSecurity.UnwrapResult.BadTag) {
                        OnUnverifiablePacket(type, peer, secured);
                    }
                    return; // forged, replayed, tampered: drop silently
                }
                byte inner = buffer[offset];
                if (inner == PeerProtocol.MsgHello || inner == PeerProtocol.MsgSecure) {
                    return; // never valid inside an envelope
                }
            }

            switch (buffer[offset]) {
                case PeerProtocol.MsgHello:
                    HandleHello(type, peer, buffer, offset, count);
                    break;

                case PeerProtocol.MsgJoin:
                    if (peer.PeerLayerState is NetConnection joining) {
                        HandleJoin(type, joining, buffer, offset, count);
                    }
                    break;

                case PeerProtocol.MsgData: {
                    if (peer.PeerLayerState is not NetConnection connection ||
                        Volatile.Read(ref connection.Announced) != 1 ||
                        count < PeerProtocol.DataHeaderSize) {
                        return; // data before the connection is open is dropped
                    }
                    DeliverIncoming(connection, buffer[offset + 1], buffer,
                                    offset + PeerProtocol.DataHeaderSize, count - PeerProtocol.DataHeaderSize);
                    break;
                }

                case PeerProtocol.MsgRelData:
                    if (peer.PeerLayerState is NetConnection relConnection &&
                        Volatile.Read(ref relConnection.Announced) == 1) {
                        relConnection.Reliable?.HandleRelData(buffer, offset, count);
                    }
                    break;

                case PeerProtocol.MsgRelAck:
                    if (peer.PeerLayerState is NetConnection ackConnection) {
                        ackConnection.Reliable?.HandleAck(buffer, offset, count);
                    }
                    break;

                case PeerProtocol.MsgBye:
                    if (peer.PeerLayerState is NetConnection byeConnection) {
                        CloseConnection(byeConnection, DisconnectReason.Remote, notifyLinks: true);
                    }
                    break;

                case PeerProtocol.MsgDegrade:
                    if (type == TransportType.Tcp && peer.PeerLayerState is NetConnection degradedConnection) {
                        // Mid-session the client lost UDP: follow it. While connecting: the old fallback.
                        if (!TryMoveUdpToTcp(degradedConnection, notifyClient: false)) {
                            HandleDegrade(degradedConnection);
                        }
                    }
                    break;

                case PeerProtocol.MsgPathMtu:
                    if (count >= 3 && peer.PeerLayerState is NetConnection measured && measured.Reliable is { } reliable) {
                        int datagramSize = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(buffer.AsSpan(offset + 1, 2));
                        reliable.FragmentSize = ReliableEndpoint.FragmentSizeForDatagram(datagramSize, enveloped: measured.Crypto != null);
                    }
                    break;

                case PeerProtocol.MsgTimeRequest:
                    if (count >= PeerProtocol.TimeRequestSize && peer.PeerLayerState is NetConnection timed &&
                        Volatile.Read(ref timed.Announced) == 1) {
                        AnswerTimeRequest(timed, type, buffer, offset);
                    }
                    break;
            }
        }

        /// <summary>Answered on the receive thread, straight away: any delay would skew the client's estimate.</summary>
        private void AnswerTimeRequest(NetConnection connection, TransportType type, byte[] buffer, int offset) {
            var response = Pooled.Rent(PeerProtocol.TimeResponseSize);
            try {
                PeerProtocol.WriteTimeResponse(response, buffer.AsSpan(offset, PeerProtocol.TimeRequestSize), TimeMs);
                SendToLinkAsync(connection, type, ReadOnlyMemory<byte>.Empty,
                                new ReadOnlyMemory<byte>(response, 0, PeerProtocol.TimeResponseSize),
                                Sending.SendPriority.High, CancellationToken.None).Forget(_logger);
            }
            catch (Exception ex) {
                _logger.Debug($"Time sync reply to {connection} failed: {ex.Message}");
            }
            finally {
                Pooled.Return(response);
            }
        }

        // ---------------------------------------------------------------- receive

        // buffer[offset..offset+count) is only valid during this call.
        private void DeliverIncoming(NetConnection connection, byte channel, byte[] buffer, int offset, int count) {
            if (!_channels.TryGetValue(channel, out var channelConfig)) {
                return; // unknown channel — config mismatch, drop
            }
            if (count > _config.MaxMessageSize + (channelConfig.NeedsTransform ? ChannelTransform.MaxOverhead : 0)) {
                _logger.Warning($"{connection} sent a {count}-byte message, above MaxMessageSize ({_config.MaxMessageSize}); disconnecting");
                CloseConnection(connection, DisconnectReason.Error, notifyLinks: true);
                return;
            }
            if (!channelConfig.NeedsTransform) {
                connection.Traffic.OnReceived(count);
                DispatchDataEvent(connection, channelConfig, channel, buffer, offset, count);
                return;
            }
            var decoded = ChannelTransform.Decode(channelConfig, connection.Crypto, buffer, offset, count,
                                                  _config.MaxMessageSize, _logger, out int length);
            if (decoded == null) {
                return;
            }
            try {
                connection.Traffic.OnReceived(length);
                DispatchDataEvent(connection, channelConfig, channel, decoded, 0, length);
            }
            finally {
                Pooled.Return(decoded);
            }
        }

        private void DispatchDataEvent(NetConnection connection, ChannelConfig channelConfig, byte channel, byte[] buffer, int offset, int count) {
            if (_dispatcher.IsImmediate) {
                RaiseData(connection, channel, buffer, offset, count); // straight from the network buffer
            }
            else if (!_dispatcher.QueueData(connection, channel, buffer, offset, count) && channelConfig.IsReliable) {
                _logger.Error($"Event queue full: closing {connection} instead of losing a reliable message on channel {channel}");
                CloseConnection(connection, DisconnectReason.Overloaded, notifyLinks: true);
            }
        }

        void IDataEventSink.RaiseQueuedData(object? source, byte channel, byte[] buffer, int length) {
            RaiseData((NetConnection)source!, channel, buffer, 0, length);
        }

        private void RaiseData(NetConnection connection, byte channel, byte[] buffer, int offset, int count) {
            var zeroCopy = MessageReceived;
            if (zeroCopy != null) {
                try {
                    zeroCopy(connection, channel, new ReadOnlyMemory<byte>(buffer, offset, count));
                }
                catch (Exception ex) {
                    _logger.Error($"Unhandled exception in MessageReceived handler: {ex}");
                }
            }
            var copying = DataReceived;
            if (copying != null) {
                try {
                    copying(connection, channel, Pooled.ToArray(buffer, offset, count));
                }
                catch (Exception ex) {
                    _logger.Error($"Unhandled exception in DataReceived handler: {ex}");
                }
            }
        }

        // ------------------------------------------------------------------- send

        internal ValueTask SendAsync(NetConnection connection, byte channel, ReadOnlyMemory<byte> data, CancellationToken ct = default) {
            var channelConfig = _config.ResolveOutgoing(_channels, channel, data.Length);
            connection.Traffic.OnSent(data.Length);
            if (!channelConfig.NeedsTransform) {
                return Route(connection, channel, channelConfig, data, ct);
            }
            // Compress/encrypt first; reliability and transports see opaque bytes.
            var encoded = ChannelTransform.Encode(channelConfig, connection.Crypto, data.Span, out int length);
            try {
                return Route(connection, channel, channelConfig, new ReadOnlyMemory<byte>(encoded, 0, length), ct);
            }
            finally {
                Pooled.Return(encoded); // every send path consumes the bytes before returning
            }
        }

        private ValueTask Route(NetConnection connection, byte channel, ChannelConfig channelConfig, ReadOnlyMemory<byte> data, CancellationToken ct) {
            var slot = channelConfig.Transport == TransportType.Udp && connection.IsDegraded
                ? TransportType.Tcp
                : channelConfig.Transport;
            if (channelConfig.Transport == TransportType.Udp && channelConfig.Reliability != ReliabilityMode.Unreliable &&
                (slot == TransportType.Udp || connection.Handover.HasStarted)) {
                if (connection.Handover.TryEnter()) {
                    try {
                        var reliable = connection.Reliable
                            ?? throw new InvalidOperationException($"Connection#{connection.Id} has no UDP link");
                        return reliable.SendAsync(channel, data, ct);
                    }
                    finally {
                        connection.Handover.Exit();
                    }
                }
                return SendAfterUdpHandover(connection, channel, channelConfig, data, ct);
            }
            if (!connection.Links.ContainsKey(slot)) {
                throw new InvalidOperationException($"Connection#{connection.Id} has no {slot} link");
            }
            // Cached 2-byte prefix + gather send: no per-send allocations at this layer.
            return SendToLinkAsync(connection, slot, PeerProtocol.DataPrefix(channel), data,
                                   PriorityMapping.ToSendPriority(channelConfig.Priority), ct);
        }

        /// <summary>
        /// UDP was lost mid-session: after the handover the channel rides TCP as plain data.
        /// (A method of its own: the lambda's captures must not cost the common path an allocation.)
        /// </summary>
        private ValueTask SendAfterUdpHandover(NetConnection connection, byte channel, ChannelConfig channelConfig, ReadOnlyMemory<byte> data, CancellationToken ct) {
            var priority = PriorityMapping.ToSendPriority(channelConfig.Priority);
            return connection.Handover.SendAfterSwitchAsync(channel, data,
                payload => SendToLinkAsync(connection, TransportType.Tcp, PeerProtocol.DataPrefix(channel), payload, priority, ct), ct);
        }

        /// <summary>
        /// Single exit for post-handshake traffic: wraps it in the authenticated envelope
        /// on encrypted connections, applies priority when the transport supports it.
        /// </summary>
        private ValueTask SendToLinkAsync(NetConnection connection, TransportType slot, ReadOnlyMemory<byte> prefix,
                                          ReadOnlyMemory<byte> payload, Sending.SendPriority priority, CancellationToken ct) {
            if (!connection.Links.TryGetValue(slot, out var peer) || peer.Owner is not { } transport) {
                return default; // link gone (e.g. degraded UDP): nothing to send on
            }
            if (connection.Crypto == null) {
                return SendRaw(transport, peer, prefix, payload, priority, ct);
            }
            var security = connection.Security[(int)slot]
                ?? throw new InvalidOperationException($"{connection}: {slot} link has no authentication keys");
            var envelope = security.WrapPooled(prefix.Span, payload.Span, out int length);
            try {
                return SendRaw(transport, peer, ReadOnlyMemory<byte>.Empty, new ReadOnlyMemory<byte>(envelope, 0, length), priority, ct);
            }
            finally {
                Pooled.Return(envelope); // transports consume the bytes before returning
            }
        }

        private static ValueTask SendRaw(IServerTransport transport, TransportPeer peer, ReadOnlyMemory<byte> prefix,
                                         ReadOnlyMemory<byte> payload, Sending.SendPriority priority, CancellationToken ct) {
            return transport is IPrioritizedServerTransport prioritized
                ? prioritized.SendAsync(peer, prefix, payload, priority, ct)
                : transport.SendAsync(peer, prefix, payload, ct);
        }

        /// <summary>A control message through the envelope; failures are logged, never thrown.</summary>
        private async Task SafeSendAsync(NetConnection connection, TransportType slot, byte[] message) {
            try {
                await SendToLinkAsync(connection, slot, ReadOnlyMemory<byte>.Empty, message,
                                      Sending.SendPriority.High, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) {
                _logger.Debug($"Control send to {connection} failed: {ex.Message}");
            }
        }

        /// <summary>Sends to every open connection; individual failures are logged, not thrown.</summary>
        public async Task BroadcastAsync(byte channel, ReadOnlyMemory<byte> data, CancellationToken ct = default) {
            // Every connection gets the message before any is awaited: one that has to wait
            // (a slow client, a full window) doesn't hold the others up.
            List<(NetConnection Connection, ValueTask Send)>? waiting = null;
            foreach (var connection in _connections.Values) {
                try {
                    var send = SendAsync(connection, channel, data, ct);
                    if (!send.IsCompletedSuccessfully) {
                        (waiting ??= new List<(NetConnection, ValueTask)>()).Add((connection, send));
                    }
                }
                catch (Exception ex) {
                    _logger.Debug($"Broadcast to {connection}: {ex.Message}");
                }
            }
            if (waiting == null) {
                return;
            }
            foreach (var (connection, send) in waiting) {
                try {
                    await send.ConfigureAwait(false);
                }
                catch (Exception ex) {
                    _logger.Debug($"Broadcast to {connection}: {ex.Message}");
                }
            }
        }

        internal async Task KickAsync(NetConnection connection, bool kicked) {
            byte reason = kicked ? PeerProtocol.ByeKicked : PeerProtocol.ByeGraceful;
            // Start every link before waiting. A blocked TCP queue must not suppress the UDP notice.
            long deadline = NetTime.NowMs + Math.Max(0, _config.CloseFlushTimeoutMs);
            int RemainingMs() => (int)Math.Max(0, deadline - NetTime.NowMs);
            using var budget = new CancellationTokenSource();
            var notices = new List<Task>();
            foreach (var kvp in connection.Links) {
                notices.Add(SendByeAsync(kvp.Key, kvp.Value));
            }
            var all = Task.WhenAll(notices);
            if (!all.IsCompleted) {
                await Task.WhenAny(all, Task.Delay(RemainingMs(), budget.Token)).ConfigureAwait(false);
                budget.Cancel();
            }
            all.ObserveFaults();
            CloseConnection(connection, DisconnectReason.Local, notifyLinks: true);

            async Task SendByeAsync(TransportType slot, TransportPeer peer) {
                try {
                    await SendToLinkAsync(connection, slot, ReadOnlyMemory<byte>.Empty, PeerProtocol.EncodeBye(reason),
                                          Sending.SendPriority.High, budget.Token).ConfigureAwait(false);
                    // Closing a link discards its queue. Flush within the same deadline.
                    if (peer.Owner is IPeerFlushingServerTransport flushing) {
                        await flushing.FlushPeerAsync(peer, RemainingMs()).ConfigureAwait(false);
                    }
                }
                catch (Exception ex) {
                    _logger.Debug($"Bye to {connection} failed: {ex.Message}");
                }
            }
        }

        private async Task SafeSendRawAsync(TransportPeer peer, byte[] packet) {
            try {
                if (peer.Owner != null) {
                    await peer.Owner.SendAsync(peer, packet).ConfigureAwait(false);
                }
            }
            catch (Exception ex) {
                _logger.Debug($"Send to {peer.EndPoint} failed: {ex.Message}");
            }
        }

        private void CloseConnection(NetConnection connection, DisconnectReason reason, bool notifyLinks, bool pendingOnly = false) {
            lock (_lifecycle) {
                if (connection.Closed == 1 || (pendingOnly && connection.Announced == 1)) {
                    return;
                }
                Volatile.Write(ref connection.Closed, 1);
                _connectionsByToken.TryRemove(connection.Token, out _);
                _connections.TryRemove(connection.Id, out _);
                ReleaseSlot(connection);
            }
            connection.Handover.Abort();
            connection.Reliable?.Dispose();
            connection.Crypto?.Dispose();
            foreach (var security in connection.Security) {
                security?.Dispose();
            }

            foreach (var kvp in connection.Links) {
                kvp.Value.PeerLayerState = null;
                if (notifyLinks) {
                    kvp.Value.Owner?.DisconnectPeer(kvp.Value);
                }
            }

            if (Volatile.Read(ref connection.Announced) == 1) {
                lock (_lifecycle) {
                    if (connection.PublishingOpen) {
                        connection.DeferredClose = reason;
                        return;
                    }
                }
                _dispatcher.Dispatch(() => ConnectionClosed?.Invoke(connection, reason));
            }
        }

        private async Task MaintenanceLoopAsync(CancellationToken ct) {
            try {
                while (!ct.IsCancellationRequested) {
                    long now = NetTime.NowMs;

                    foreach (var kvp in _pendingPeers) {
                        if (now > kvp.Value.DeadlineMs && _pendingPeers.TryRemove(kvp.Key, out var entry)) {
                            _logger.Debug($"Evicting {kvp.Key.EndPoint}: no Hello within timeout");
                            kvp.Key.Owner?.DisconnectPeer(kvp.Key);
                        }
                    }

                    foreach (var kvp in _connectionsByToken) {
                        var connection = kvp.Value;
                        if (Volatile.Read(ref connection.Announced) == 0 &&
                            now - connection.CreatedAtMs > _config.ConnectTimeoutMs) {
                            _logger.Debug($"Closing {connection}: handshake/join incomplete within timeout");
                            CloseConnection(connection, DisconnectReason.Timeout, notifyLinks: true, pendingOnly: true);
                        }
                    }

                    await Task.Delay(250, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) { }
        }

        /// <summary>Drains queued events (Polled mode). Returns the number of events handled.</summary>
        public int PollEvents(int maxEvents = int.MaxValue) => _dispatcher.Poll(maxEvents);

        public Task StopAsync() {
            (CancellationTokenSource Cancel, TaskCompletionSource<bool> Done)? startup;
            TaskCompletionSource<bool> stopped;
            lock (_lifecycle) {
                if (_stopping != null) {
                    // A synchronous Dispose from a shutdown callback must not wait on itself.
                    return ReferenceEquals(StopContext.Value, _stopping) ? Task.CompletedTask : _stopping;
                }
                if (_running == 0) {
                    return Task.CompletedTask;
                }
                stopped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                _stopping = stopped.Task;
                Volatile.Write(ref _running, 2);
                startup = _startup;
            }
            _ = CompleteStopAsync(startup, stopped);
            return stopped.Task;
        }

        private async Task CompleteStopAsync((CancellationTokenSource Cancel, TaskCompletionSource<bool> Done)? startup,
                                             TaskCompletionSource<bool> stopped) {
            StopContext.Value = stopped.Task;
            Exception? error = null;
            try {
                // Startup owns the listener list until its last bind or rollback finishes.
                if (startup is { } pending) {
                    try {
                        pending.Cancel.Cancel();
                    }
                    catch (ObjectDisposedException) { } // startup finished first
                    await pending.Done.Task.ConfigureAwait(false);
                }
                await StopCoreAsync().ConfigureAwait(false);
            }
            catch (Exception ex) {
                error = ex;
            }
            lock (_lifecycle) {
                _stopping = null;
                Volatile.Write(ref _running, 0);
                if (error == null) {
                    stopped.SetResult(true);
                }
                else {
                    stopped.SetException(error);
                }
            }
        }

        private async Task StopCoreAsync() {
            _cts?.Cancel();

            var byes = new List<Task>(); // together: one stalled client must not delay the rest
            foreach (var connection in _connections.Values) {
                byes.Add(KickAsync(connection, kicked: false)); // shutdown: clients may reconnect
            }
            await Task.WhenAll(byes).ConfigureAwait(false);
            foreach (var connection in _connectionsByToken.Values) {
                CloseConnection(connection, DisconnectReason.Local, notifyLinks: true); // half-open handshakes
            }
            await StopTransportsAsync().ConfigureAwait(false);

            _pendingPeers.Clear();
            _connectionsByToken.Clear();
            _connections.Clear();
            ResetListenerState();
            _cts?.Dispose();
            _cts = null;
        }

        private void ResetListenerState() {
            _transports.Clear();
            foreach (var listener in _extraListeners) {
                listener.Port = 0;
            }
            Port = 0;
        }

        private async Task StopTransportsAsync() {
            foreach (var (_, transport) in _transports) {
                try {
                    await transport.StopAsync().ConfigureAwait(false);
                }
                catch (Exception ex) {
                    _logger.Debug($"Transport stop: {ex.Message}");
                }
            }
        }

        public void Dispose() => StopAsync().GetAwaiter().GetResult();
    }
}
