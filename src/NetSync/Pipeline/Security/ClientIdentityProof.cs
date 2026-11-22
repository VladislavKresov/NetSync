using System;
using System.Security.Cryptography;
using System.Text;

namespace NetSync.Pipeline.Security {
    /// <summary>
    /// The client's proof that it holds the private key of the identity it presents
    /// (feature bit 3, see Handshake v4). It travels inside the encrypted Join:
    ///
    /// key   = HKDF-SHA256(ikm = X25519(client identity, server ephemeral), salt = SHA-256(transcript), info = "NetSync/4 client identity")
    /// proof = HMAC-SHA256(key, "NetSync/4 client proof" ‖ client identity public key)
    ///
    /// Only the holder of the identity's private key can compute the shared secret with the
    /// server's ephemeral key; the server's ephemeral key is new in every session and the
    /// transcript binds the proof to this handshake, so a proof can be neither replayed nor
    /// forwarded by a man-in-the-middle (he would have shown the client his own ephemeral key).
    /// </summary>
    internal static class ClientIdentityProof {
        public const int Size = 32;

        private static readonly byte[] KeyInfo = Encoding.ASCII.GetBytes("NetSync/4 client identity");
        private static readonly byte[] ProofLabel = Encoding.ASCII.GetBytes("NetSync/4 client proof");

        public static byte[] Compute(ReadOnlySpan<byte> sharedSecret, ReadOnlySpan<byte> transcriptHash, ReadOnlySpan<byte> identityPublicKey) {
            var key = Hkdf.DeriveKey(sharedSecret, transcriptHash, KeyInfo, 32);
            try {
                var message = new byte[ProofLabel.Length + identityPublicKey.Length];
                ProofLabel.CopyTo(message, 0);
                identityPublicKey.CopyTo(message.AsSpan(ProofLabel.Length));
                using var hmac = new HMACSHA256(key);
                return hmac.ComputeHash(message);
            }
            finally {
                Array.Clear(key, 0, key.Length);
            }
        }

        public static bool Verify(ReadOnlySpan<byte> sharedSecret, ReadOnlySpan<byte> transcriptHash, ReadOnlySpan<byte> identityPublicKey,
                                  ReadOnlySpan<byte> proof) {
            var expected = Compute(sharedSecret, transcriptHash, identityPublicKey);
            return proof.Length == Size && ConnectionCrypto.FixedTimeEquals(expected, proof);
        }
    }
}
