using System;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using NetSync.Discovery;
using Xunit;

namespace NetSync.Tests {
    public class DiscoveryTests {
        [Fact]
        public void Message_Roundtrips() {
            var datagram = DiscoveryMessage.Encode("MyGame", 7777);
            Assert.True(DiscoveryMessage.TryDecode(datagram, out var appId, out var port));
            Assert.Equal("MyGame", appId);
            Assert.Equal(7777, port);
        }

        [Fact]
        public void Garbage_And_Foreign_Datagrams_Are_Ignored() {
            Assert.False(DiscoveryMessage.TryDecode(new byte[] { 1, 2, 3 }, out _, out _));
            Assert.False(DiscoveryMessage.TryDecode(new byte[64], out _, out _)); // wrong magic
            var truncated = DiscoveryMessage.Encode("MyGame", 7777).AsSpan(0, 8);
            Assert.False(DiscoveryMessage.TryDecode(truncated, out _, out _));
        }

        [Fact]
        public async Task Listener_Finds_Broadcasting_Server() {
            using var listener = new LanServerListener("DiscoveryTestApp", discoveryPort: 0);
            var found = new TaskCompletionSource<IPEndPoint>(TaskCreationOptions.RunContinuationsAsynchronously);
            listener.ServerFound += endpoint => found.TrySetResult(endpoint);
            listener.Start();

            using var broadcaster = new LanServerBroadcaster("DiscoveryTestApp", serverPort: 7777, intervalMs: 100) {
                // Deterministic in CI: point straight at the listener instead of broadcasting.
                TargetOverride = new IPEndPoint(IPAddress.Loopback, listener.Port)
            };
            broadcaster.Start();

            var completed = await Task.WhenAny(found.Task, Task.Delay(10_000));
            Assert.Same(found.Task, completed);
            var server = await found.Task;
            Assert.Equal(7777, server.Port);
        }

        [Theory]
        [InlineData("25.12.34.56", "255.0.0.0", "25.255.255.255")]       // Hamachi's /8
        [InlineData("26.1.2.3", "255.0.0.0", "26.255.255.255")]          // Radmin VPN
        [InlineData("192.168.1.42", "255.255.255.0", "192.168.1.255")]   // home LAN
        [InlineData("10.147.20.5", "255.255.255.0", "10.147.20.255")]    // ZeroTier
        [InlineData("172.16.5.9", "255.255.0.0", "172.16.255.255")]
        public void Each_Interface_Announces_To_Its_Own_Subnet(string address, string mask, string expected) {
            var targets = LanServerBroadcaster.BroadcastTargets(IPAddress.Parse(address), IPAddress.Parse(mask)).ToList();
            Assert.Equal(new[] { IPAddress.Parse(expected), IPAddress.Broadcast }, targets);
        }

        [Theory]
        [InlineData("255.255.255.255")] // point-to-point /32 (some VPNs)
        [InlineData("255.255.255.254")] // /31
        [InlineData(null)]              // no mask reported
        public void Without_A_Subnet_Only_The_Limited_Broadcast_Is_Used(string? mask) {
            var targets = LanServerBroadcaster.BroadcastTargets(IPAddress.Parse("10.8.0.2"), mask == null ? null : IPAddress.Parse(mask)).ToList();
            Assert.Equal(new[] { IPAddress.Broadcast }, targets);
        }

        [Fact]
        public async Task Extra_Targets_Reach_A_Listener_The_Broadcasts_Miss() {
            using var listener = new LanServerListener("DiscoveryTestApp", discoveryPort: 0);
            var found = new TaskCompletionSource<IPEndPoint>(TaskCreationOptions.RunContinuationsAsynchronously);
            listener.ServerFound += endpoint => found.TrySetResult(endpoint);
            listener.Start();

            using var broadcaster = new LanServerBroadcaster("DiscoveryTestApp", serverPort: 7779, discoveryPort: listener.Port, intervalMs: 100);
            broadcaster.LocalAddresses.Add(IPAddress.Parse("203.0.113.7")); // no such interface: no broadcasts at all
            broadcaster.ExtraTargets.Add(IPAddress.Loopback);              // but a unicast target of our own
            broadcaster.Start();

            Assert.Same(found.Task, await Task.WhenAny(found.Task, Task.Delay(10_000)));
            Assert.Equal(7779, (await found.Task).Port);
        }

        [Fact]
        public async Task Listener_Ignores_Other_AppIds() {
            using var listener = new LanServerListener("AppA", discoveryPort: 0);
            int foundCount = 0;
            listener.ServerFound += _ => foundCount++;
            listener.Start();

            using var broadcaster = new LanServerBroadcaster("AppB", serverPort: 7778, intervalMs: 50) {
                TargetOverride = new IPEndPoint(IPAddress.Loopback, listener.Port)
            };
            broadcaster.Start();

            await Task.Delay(500);
            Assert.Equal(0, foundCount);
        }
    }
}
