using System;
using System.Collections.Generic;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using NetSync.Diagnostics;

namespace NetSync.Discovery {
    /// <summary>
    /// Announces a server on the local network: periodically broadcasts a discovery datagram
    /// from every active IPv4 interface — physical adapters and virtual ones alike (Hamachi,
    /// Radmin VPN, ZeroTier, WireGuard…). Each interface gets its subnet's directed broadcast
    /// (e.g. 25.255.255.255 on Hamachi's /8) besides 255.255.255.255: Windows sends the latter
    /// out of one preferred interface only, so virtual LANs never heard it.
    /// <see cref="LocalAddresses"/> limits the interfaces, <see cref="ExtraTargets"/> adds
    /// destinations (a known peer, a broadcast address of your own).
    /// </summary>
    public sealed class LanServerBroadcaster : IDisposable {
        /// <summary>Default UDP port the discovery datagrams are sent to.</summary>
        public const int DefaultDiscoveryPort = 47777;

        private readonly string _appId;
        private readonly int _serverPort;
        private readonly int _discoveryPort;
        private readonly int _intervalMs;
        private readonly INetLogger _logger;
        private CancellationTokenSource? _cts;
        private byte[] _payload = Array.Empty<byte>();

        /// <summary>
        /// The server's own description, sent with every announcement (name, map, player
        /// count…; up to 1 KB). Change it any time — the next announcement carries it.
        /// </summary>
        public byte[] Payload {
            get => Volatile.Read(ref _payload);
            set {
                var payload = value ?? Array.Empty<byte>();
                if (payload.Length > DiscoveryMessage.MaxPayloadBytes) {
                    throw new ArgumentException($"A discovery payload is limited to {DiscoveryMessage.MaxPayloadBytes} bytes", nameof(value));
                }
                Volatile.Write(ref _payload, payload);
            }
        }

        /// <summary>
        /// Announce only from these local addresses (one adapter: the LAN, a VPN). Empty
        /// (default) = every active IPv4 interface. Read at every announcement.
        /// </summary>
        public List<IPAddress> LocalAddresses { get; } = new List<IPAddress>();

        /// <summary>
        /// Extra destinations, sent to besides the broadcasts: unicast addresses of known hosts,
        /// or a broadcast address the automatic choice misses. Read at every announcement.
        /// </summary>
        public List<IPAddress> ExtraTargets { get; } = new List<IPAddress>();

        /// <summary>Test hook: when set, datagrams go only to this endpoint instead of broadcast.</summary>
        internal IPEndPoint? TargetOverride { get; set; }

        /// <param name="appId">Application identity; listeners only react to a matching id.</param>
        /// <param name="serverPort">The port clients should connect to.</param>
        /// <param name="discoveryPort">UDP port listeners are bound to.</param>
        /// <param name="intervalMs">Broadcast period.</param>
        /// <param name="logger">Optional logger.</param>
        public LanServerBroadcaster(string appId, int serverPort, int discoveryPort = DefaultDiscoveryPort,
                                    int intervalMs = 2000, INetLogger? logger = null) {
            _appId = appId ?? throw new ArgumentNullException(nameof(appId));
            _serverPort = serverPort;
            _discoveryPort = discoveryPort;
            _intervalMs = intervalMs;
            _logger = logger ?? NullNetLogger.Instance;
        }

        public void Start() {
            if (_cts != null) {
                return;
            }
            _cts = new CancellationTokenSource();
            var token = _cts.Token;
            _ = Task.Run(() => BroadcastLoopAsync(token));
        }

        public void Stop() {
            _cts?.Cancel();
            _cts?.Dispose();
            _cts = null;
        }

        private async Task BroadcastLoopAsync(CancellationToken ct) {
            try {
                while (!ct.IsCancellationRequested) {
                    SendOnce(DiscoveryMessage.Encode(_appId, _serverPort, Payload));
                    await Task.Delay(_intervalMs, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) { }
        }

        private void SendOnce(byte[] message) {
            if (TargetOverride != null) {
                try {
                    using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
                    socket.SendTo(message, TargetOverride);
                }
                catch (SocketException ex) {
                    _logger.Debug($"Discovery send failed: {ex.Message}");
                }
                return;
            }

            // From each interface to its own subnet's broadcast and to 255.255.255.255: one socket
            // per interface, because a socket only reaches the networks of the address it is bound to.
            List<IPAddress> only, extra;
            lock (LocalAddresses) {
                only = new List<IPAddress>(LocalAddresses);
            }
            lock (ExtraTargets) {
                extra = new List<IPAddress>(ExtraTargets);
            }
            bool sent = false;
            foreach (var (local, mask) in GetInterfaceAddresses()) {
                if (only.Count > 0 && !only.Contains(local)) {
                    continue;
                }
                foreach (var target in BroadcastTargets(local, mask)) {
                    sent |= Send(message, local, target);
                }
            }
            if (!sent && only.Count == 0) {
                // No interface list (some platforms hide it): let the OS pick, rather than announcing nowhere.
                sent = Send(message, IPAddress.Any, IPAddress.Broadcast);
            }
            foreach (var target in extra) {
                Send(message, IPAddress.Any, target);
            }
        }

        private bool Send(byte[] message, IPAddress localAddress, IPAddress target) {
            try {
                using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
                socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.Broadcast, true);
                socket.Bind(new IPEndPoint(localAddress, 0));
                socket.SendTo(message, new IPEndPoint(target, _discoveryPort));
                return true;
            }
            catch (SocketException ex) {
                _logger.Debug($"Discovery announcement from {localAddress} to {target} failed: {ex.Message}");
                return false;
            }
        }

        /// <summary>
        /// Where an interface with <paramref name="address"/>/<paramref name="mask"/> announces:
        /// its subnet's directed broadcast (address | ~mask) — none on a point-to-point /31 or /32 —
        /// and the limited broadcast 255.255.255.255.
        /// </summary>
        internal static IEnumerable<IPAddress> BroadcastTargets(IPAddress address, IPAddress? mask) {
            if (mask != null) {
                var bytes = address.GetAddressBytes();
                var maskBytes = mask.GetAddressBytes();
                int prefix = 0;
                foreach (var b in maskBytes) {
                    for (int bit = 7; bit >= 0; bit--) {
                        prefix += (b >> bit) & 1;
                    }
                }
                if (bytes.Length == 4 && maskBytes.Length == 4 && prefix > 0 && prefix < 31) {
                    for (int k = 0; k < 4; k++) {
                        bytes[k] = (byte)(bytes[k] | ~maskBytes[k]);
                    }
                    yield return new IPAddress(bytes);
                }
            }
            yield return IPAddress.Broadcast;
        }

        /// <summary>
        /// IPv4 address and mask of every interface that is up — by state, not by type: VPN
        /// adapters report as Ethernet, Tunnel, Ppp or Unknown depending on the product.
        /// </summary>
        private IEnumerable<(IPAddress Address, IPAddress? Mask)> GetInterfaceAddresses() {
            NetworkInterface[] interfaces;
            try {
                interfaces = NetworkInterface.GetAllNetworkInterfaces();
            }
            catch (NetworkInformationException) {
                yield break;
            }

            foreach (var adapter in interfaces) {
                if (adapter.OperationalStatus != OperationalStatus.Up ||
                    adapter.NetworkInterfaceType == NetworkInterfaceType.Loopback ||
                    !adapter.Supports(NetworkInterfaceComponent.IPv4)) {
                    continue;
                }
                UnicastIPAddressInformationCollection addresses;
                try {
                    addresses = adapter.GetIPProperties().UnicastAddresses;
                }
                catch (NetworkInformationException) {
                    continue;
                }
                foreach (var unicast in addresses) {
                    if (unicast.Address.AddressFamily != AddressFamily.InterNetwork || IPAddress.IsLoopback(unicast.Address)) {
                        continue;
                    }
                    IPAddress? mask = null;
                    try {
                        mask = unicast.IPv4Mask; // not available everywhere: then only the limited broadcast
                    }
                    catch (Exception ex) when (ex is PlatformNotSupportedException || ex is NotImplementedException) {
                        _logger.Debug($"No subnet mask for {unicast.Address}: {ex.Message}");
                    }
                    yield return (unicast.Address, mask);
                }
            }
        }

        public void Dispose() => Stop();
    }
}
