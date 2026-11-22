using System;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using NetSync.Internal;
using NetSync.Peers;
using NetSync.Pipeline.Security;
using NetSync.Transports;
using Xunit;

namespace NetSync.Tests {
    /// <summary>Mutual authentication (client identities) and the session binding for pairing by code.</summary>
    public class ClientIdentityTests {
        private static readonly byte[] Psk = Encoding.ASCII.GetBytes("client-identity-tests-psk-32-byt");

        private static NetConfig Config(KeyExchangeMode mode, NetIdentity? serverIdentity = null) {
            var config = new NetConfig { EventDelivery = EventDelivery.Immediate };
            config.Channels[0] = new ChannelConfig(TransportType.Tcp);
            config.Channels[1] = new ChannelConfig(TransportType.Udp, ReliabilityMode.ReliableOrdered);
            config.Encryption.Mode = mode;
            if (mode == KeyExchangeMode.PresharedKey) {
                config.Encryption.PresharedKey = Psk;
            }
            config.Encryption.ServerIdentity = serverIdentity;
            return config;
        }

        private static async Task<(NetServer Server, int Port, TaskCompletionSource<NetConnection> Opened)> StartServerAsync(NetConfig config) {
            var server = new NetServer(config);
            var opened = new TaskCompletionSource<NetConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.ConnectionOpened += connection => opened.TrySetResult(connection);
            int port = await server.StartAsync(0);
            return (server, port, opened);
        }

        [Theory]
        [InlineData(KeyExchangeMode.PresharedKey)]
        [InlineData(KeyExchangeMode.Ecdh)]
        public async Task A_Trusted_Client_Connects_And_The_Server_Knows_Who_It_Is(KeyExchangeMode mode) {
            using var clientIdentity = NetIdentity.Generate();
            var serverConfig = Config(mode);
            serverConfig.Encryption.TrustedClientKeys.Add(clientIdentity.PublicKey);
            var (server, port, opened) = await StartServerAsync(serverConfig);
            using var _ = server;
            byte[]? seenByApprover = null;
            server.ConnectionApprover = request => {
                seenByApprover = request.ClientIdentityKey.ToArray();
                return new ValueTask<ConnectionDecision>(ConnectionDecision.Accept());
            };

            var clientConfig = Config(mode);
            clientConfig.Encryption.ClientIdentity = clientIdentity;
            using var client = new NetClient(clientConfig);
            await client.ConnectAsync("127.0.0.1", port);
            var connection = await opened.Task;

            Assert.Equal(clientIdentity.PublicKey, connection.ClientIdentityKey.ToArray());
            Assert.Equal(clientIdentity.PublicKey, seenByApprover);
        }

        [Fact]
        public async Task An_Untrusted_Client_Is_Refused() {
            using var stranger = NetIdentity.Generate();
            using var friend = NetIdentity.Generate();
            var serverConfig = Config(KeyExchangeMode.PresharedKey);
            serverConfig.Encryption.TrustedClientKeys.Add(friend.PublicKey);
            var (server, port, _) = await StartServerAsync(serverConfig);
            using var __ = server;

            var clientConfig = Config(KeyExchangeMode.PresharedKey);
            clientConfig.Encryption.ClientIdentity = stranger;
            using var client = new NetClient(clientConfig);
            var refused = await Assert.ThrowsAsync<ConnectionRejectedException>(() => client.ConnectAsync("127.0.0.1", port));
            Assert.Contains("not trusted", refused.Reason);
        }

        [Fact]
        public async Task A_Server_That_Requires_An_Identity_Refuses_A_Client_Without_One() {
            using var friend = NetIdentity.Generate();
            var serverConfig = Config(KeyExchangeMode.Ecdh);
            serverConfig.Encryption.TrustedClientKeys.Add(friend.PublicKey);
            var (server, port, _) = await StartServerAsync(serverConfig);
            using var __ = server;

            using var client = new NetClient(Config(KeyExchangeMode.Ecdh));
            var refused = await Assert.ThrowsAsync<ConnectionRejectedException>(() => client.ConnectAsync("127.0.0.1", port));
            Assert.Contains("requires a client identity", refused.Reason);
        }

        [Fact]
        public async Task Without_A_Trust_List_Identities_Are_Optional() {
            var (server, port, opened) = await StartServerAsync(Config(KeyExchangeMode.PresharedKey));
            using var _ = server;
            using var anonymous = new NetClient(Config(KeyExchangeMode.PresharedKey));
            await anonymous.ConnectAsync("127.0.0.1", port);
            Assert.True((await opened.Task).ClientIdentityKey.IsEmpty);
        }

        [Fact]
        public async Task Both_Ends_Share_The_Session_Binding_And_It_Is_New_Every_Session() {
            using var serverIdentity = NetIdentity.Generate();
            var serverConfig = Config(KeyExchangeMode.Ecdh, serverIdentity);
            var server = new NetServer(serverConfig);
            using var _ = server;
            var connections = new System.Collections.Concurrent.ConcurrentQueue<NetConnection>();
            server.ConnectionOpened += connections.Enqueue;
            int port = await server.StartAsync(0);

            using var first = new NetClient(Config(KeyExchangeMode.Ecdh));
            using var second = new NetClient(Config(KeyExchangeMode.Ecdh));
            await first.ConnectAsync("127.0.0.1", port);
            await second.ConnectAsync("127.0.0.1", port);
            Assert.True(await Eventually.HoldsAsync(() => connections.Count == 2));

            var bindings = connections.ToDictionary(c => Convert.ToHexString(c.SessionBinding.Span), c => c);
            Assert.Equal(32, first.SessionBinding.Length);
            Assert.Contains(Convert.ToHexString(first.SessionBinding.Span), bindings.Keys); // the server holds the same value
            Assert.Contains(Convert.ToHexString(second.SessionBinding.Span), bindings.Keys);
            Assert.NotEqual(Convert.ToHexString(first.SessionBinding.Span), Convert.ToHexString(second.SessionBinding.Span));

            string code = PairingCode.FromBinding(first.SessionBinding.Span);
            Assert.Equal(6, code.Length);
            Assert.All(code, character => Assert.True(char.IsDigit(character)));
        }

        [Fact]
        public void A_Client_Identity_Needs_A_Key_Exchange() {
            var config = Config(KeyExchangeMode.None);
            config.Encryption.ClientIdentity = NetIdentity.Generate();
            var error = Assert.Throws<InvalidOperationException>(() => new NetClient(config));
            Assert.Contains("key exchange", error.Message);
        }

        // ------------------------------------------------------------ the proof itself

        private static byte[] Shared(byte[] privateKey, byte[] publicKey) {
            var shared = new byte[X25519.KeySize];
            Assert.True(X25519.TrySharedSecret(privateKey, publicKey, shared));
            return shared;
        }

        private static (byte[] Private, byte[] Public) KeyPair() {
            var privateKey = new byte[X25519.KeySize];
            X25519.GeneratePrivateKey(privateKey);
            var publicKey = new byte[X25519.KeySize];
            X25519.PublicKey(privateKey, publicKey);
            return (privateKey, publicKey);
        }

        [Fact]
        public void The_Proof_Holds_Only_For_The_Key_Its_Maker_Owns_In_This_Session() {
            var client = KeyPair();
            var impostor = KeyPair();
            var serverEphemeral = KeyPair();
            var otherServerEphemeral = KeyPair();
            var transcriptHash = Enumerable.Range(0, 32).Select(i => (byte)i).ToArray();

            var proof = ClientIdentityProof.Compute(Shared(client.Private, serverEphemeral.Public), transcriptHash, client.Public);
            // The server checks with its ephemeral private key and the presented public key.
            Assert.True(ClientIdentityProof.Verify(Shared(serverEphemeral.Private, client.Public), transcriptHash, client.Public, proof));

            // Someone claiming the client's public key without its private key:
            var forged = ClientIdentityProof.Compute(Shared(impostor.Private, serverEphemeral.Public), transcriptHash, client.Public);
            Assert.False(ClientIdentityProof.Verify(Shared(serverEphemeral.Private, client.Public), transcriptHash, client.Public, forged));

            // Replayed into another session (another transcript):
            var otherTranscript = (byte[])transcriptHash.Clone();
            otherTranscript[0] ^= 1;
            Assert.False(ClientIdentityProof.Verify(Shared(serverEphemeral.Private, client.Public), otherTranscript, client.Public, proof));

            // Forwarded by a man-in-the-middle to the real server (made for his ephemeral key, not the server's):
            var made = ClientIdentityProof.Compute(Shared(client.Private, otherServerEphemeral.Public), transcriptHash, client.Public);
            Assert.False(ClientIdentityProof.Verify(Shared(serverEphemeral.Private, client.Public), transcriptHash, client.Public, made));
        }
    }
}
