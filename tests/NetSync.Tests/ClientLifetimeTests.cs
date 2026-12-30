using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using NetSync.Peers;
using Xunit;

namespace NetSync.Tests {
    public class ClientLifetimeTests {
        private static NetConfig Config(InMemoryNetwork network) {
            var config = new NetConfig { EventDelivery = EventDelivery.Immediate };
            config.Channels[0] = new ChannelConfig(TransportType.Tcp);
            config.TransportFactories[TransportType.Tcp] = network.Factory;
            return config;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Closing_During_Approval_Cancels_The_Attempt(bool dispose) {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            var requested = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var approval = new TaskCompletionSource<ConnectionDecision>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.ConnectionApprover = _ => {
                requested.TrySetResult(true);
                return new ValueTask<ConnectionDecision>(approval.Task);
            };
            int port = await server.StartAsync(0);
            using var client = new NetClient(Config(network));
            int connected = 0;
            client.Connected += () => Interlocked.Increment(ref connected);
            var attempt = client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port));
            await requested.Task.WaitAsync(TimeSpan.FromSeconds(5));

            if (dispose) {
                client.Dispose();
            }
            else {
                client.Disconnect();
            }
            approval.SetResult(ConnectionDecision.Accept());
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => attempt.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.False(client.IsConnected);
            Assert.Equal(0, Volatile.Read(ref connected));
            Assert.False(Assert.Single(network.Clients).IsConnected);

            if (!dispose) {
                await client.ConnectAsync("127.0.0.1", port);
                Assert.True(client.IsConnected);
                Assert.Equal(1, Volatile.Read(ref connected));
            }
        }

        [Fact]
        public async Task Immediate_Disconnected_Handler_Can_Stop_Automatic_Reconnect() {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            int port = await server.StartAsync(0);
            var config = Config(network);
            config.Reconnect = new ReconnectPolicy { InitialDelayMs = 0, MaxAttempts = 1 };
            using var client = new NetClient(config);
            var reconnecting = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.Reconnecting += _ => reconnecting.TrySetResult(true);
            client.Disconnected += _ => client.Disconnect();
            await client.ConnectAsync("127.0.0.1", port);

            var link = Assert.Single(network.Clients);
            // This handler runs after NetClient has processed the entire remote close.
            var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            link.Disconnected += _ => closed.TrySetResult(true);
            link.CloseFromServer();
            await closed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.ThrowsAsync<TimeoutException>(() => reconnecting.Task.WaitAsync(TimeSpan.FromMilliseconds(500)));
            Assert.Single(network.Clients);
            Assert.False(client.IsConnected);
        }
    }
}
