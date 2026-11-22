using System;
using System.Buffers.Binary;

namespace NetSync.Peers {
    /// <summary>
    /// A short code for people to compare when pairing two devices without a pre-shared key or a
    /// pinned identity: both sides show <see cref="FromBinding"/> of their session binding
    /// (<see cref="NetClient.SessionBinding"/>, <see cref="NetConnection.SessionBinding"/>). Equal
    /// codes mean the two talk to each other directly; a man-in-the-middle would hold two
    /// sessions with different secrets and, unable to choose them, would show different codes
    /// (he gets one guess: 1 in a million with 6 digits).
    /// </summary>
    public static class PairingCode {
        /// <summary>The binding as <paramref name="digits"/> decimal digits (4–12), e.g. "804 517" style values without a separator.</summary>
        public static string FromBinding(ReadOnlySpan<byte> binding, int digits = 6) {
            if (binding.Length < 8) {
                throw new ArgumentException("A session binding (32 bytes) is required; it is empty without a key exchange.", nameof(binding));
            }
            if (digits < 4 || digits > 12) {
                throw new ArgumentOutOfRangeException(nameof(digits), "Between 4 and 12 digits");
            }
            ulong modulus = 1;
            for (int i = 0; i < digits; i++) {
                modulus *= 10;
            }
            ulong value = BinaryPrimitives.ReadUInt64BigEndian(binding) % modulus;
            return value.ToString().PadLeft(digits, '0');
        }
    }
}
