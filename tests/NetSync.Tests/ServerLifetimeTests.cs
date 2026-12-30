using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using NetSync.Peers;
using Xunit;

namespace NetSync.Tests {
    public class ServerLifetimeTests {
        private static NetConfig Config(InMemoryNetwork network) {
            var config = new NetConfig { EventDelivery = EventDelivery.Immediate, MaxConnections = 1 };
            config.Channels[0] = new ChannelConfig(TransportType.Tcp);
            config.TransportFactories[TransportType.Tcp] = network.Factory;
            return config;
        }

        [Fact]
        public async Task Closing_From_Opened_Publishes_Closed_After_All_Opened_Handlers() {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            int port = await server.StartAsync(0);
            var events = new ConcurrentQueue<string>();
            var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.ConnectionOpened += connection => {
                events.Enqueue("opening");
                connection.DisconnectAsync().GetAwaiter().GetResult();
            };
            server.ConnectionOpened += _ => events.Enqueue("opened");
            server.ConnectionClosed += (_, _) => {
                events.Enqueue("closed");
                closed.TrySetResult(true);
            };
            using var client = new NetClient(Config(network));
            using var cancel = new CancellationTokenSource();
            var attempt = client.ConnectAsync("127.0.0.1", port, cancel.Token);
            await closed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<Exception>(() => attempt);
            Assert.Equal(new[] { "opening", "opened", "closed" }, events);
            Assert.Empty(server.Connections);
        }

        [Fact]
        public async Task A_Late_Approval_Cannot_Reopen_A_Connection_After_Restart() {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            int port = await server.StartAsync(0);
            var pending = new TaskCompletionSource<NetConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var decision = new TaskCompletionSource<ConnectionDecision>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.ConnectionApprover = request => {
                pending.TrySetResult(request.Connection);
                return new ValueTask<ConnectionDecision>(decision.Task);
            };
            using var first = new NetClient(Config(network));
            var attempt = first.ConnectAsync("127.0.0.1", port);
            var old = await pending.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(old.HoldsSlot);
            await server.StopAsync();
            Assert.False(old.HoldsSlot);
            await Assert.ThrowsAnyAsync<Exception>(() => attempt);

            server.ConnectionApprover = null;
            await server.StartAsync(port);
            decision.SetResult(ConnectionDecision.Accept());
            using var second = new NetClient(Config(network));
            await second.ConnectAsync("127.0.0.1", port);
            Assert.False(old.IsConnected);
            Assert.Equal(second.ConnectionId, Assert.Single(server.Connections).Id);
        }

        [Fact]
        public async Task Rejection_Returns_The_Slot_Before_Flushing_The_Notice() {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            int port = await server.StartAsync(0);
            var slotAtFlush = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            server.ConnectionApprover = request => {
                network.ServerSendOverride = _ => {
                    slotAtFlush.TrySetResult(request.Connection.HoldsSlot);
                    return default;
                };
                return ConnectionDecision.Reject("try again");
            };
            using var client = new NetClient(Config(network));
            using var cancel = new CancellationTokenSource();
            var attempt = client.ConnectAsync("127.0.0.1", port, cancel.Token);
            bool held = await slotAtFlush.Task.WaitAsync(TimeSpan.FromSeconds(5));
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<Exception>(() => attempt);
            Assert.False(held);
        }

        [Fact]
        public async Task Concurrent_Stops_Share_Cleanup_And_Allow_Reentrant_Dispose() {
            var network = new InMemoryNetwork();
            using var server = new NetServer(Config(network));
            int port = await server.StartAsync(0);
            using var client = new NetClient(Config(network));
            await client.ConnectAsync("127.0.0.1", port);
            var writable = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            network.ServerSendOverride = ct => new ValueTask(writable.Task.WaitAsync(ct));
            int closed = 0;
            server.ConnectionClosed += (_, _) => {
                server.Dispose();
                Interlocked.Increment(ref closed);
            };
            var stopping = server.StopAsync();
            var secondStop = server.StopAsync();
            Assert.False(secondStop.IsCompleted);
            writable.SetResult(true);
            await Task.WhenAll(stopping, secondStop).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, Volatile.Read(ref closed));
            Assert.Equal(0, server.Port);
            Assert.False(network.TryGetServer(port, out _));
            Assert.Equal(port, await server.StartAsync(port));
        }
    }
}
