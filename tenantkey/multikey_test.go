package tenantkey

import (
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/mlkem"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/multiformats/go-multibase"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

// The RFC 7748 §6.1 X25519 public key ("Alice") and its Multikey form: the
// same vector hilt's wrap-key encoder pins, so the two ends cannot drift.
const (
	rfc7748AlicePub = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
	rfc7748AliceKID = "z6LSkdrX4EvewpktHBjvNxRDogPdC5iVF8LT3LPKefGAgi89"
)

func TestDecodeKey_X25519Vector(t *testing.T) {
	k, err := DecodeKey(rfc7748AliceKID)
	require.NoError(t, err, "DecodeKey")
	require.Equal(t, KEMX25519, k.KEM, "kem")
	require.Nil(t, k.Hybrid, "hybrid key set on an X25519 key")
	got := hex.EncodeToString(k.X25519.Bytes())
	require.Equal(t, rfc7748AlicePub, got, "decoded key")
	require.Equal(t, rfc7748AliceKID, EncodePublicKey(k.X25519), "EncodePublicKey")
	require.Equal(t, rfc7748AliceKID, k.KID, "kid")
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	require.NoError(t, err)
	kid := EncodePublicKey(priv.PublicKey())
	back, err := DecodeKey(kid)
	require.NoError(t, err, "DecodeKey(%s)", kid)
	require.True(t, back.X25519.Equal(priv.PublicKey()), "round trip changed the key")
}

func TestDecodeKey_RejectsOtherKeyTypes(t *testing.T) {
	// An ed25519 did:key identifier (multicodec ed25519-pub 0xed).
	const ed25519 = "z6MkjFRxLLGdBqQSLkZbVnuwUFiomK8eGBkPtim9ETvP7vec"
	_, err := DecodeKey(ed25519)
	require.ErrorIs(t, err, ErrBadWrapKey, "ed25519 key")
	_, err = DecodeKey("not-multibase")
	require.Error(t, err, "garbage decoded without error")
	// Right codec, wrong length: the x25519-pub prefix and 31 key bytes.
	// Built from bytes: a cut-short multibase string decodes to other bytes.
	short, err := multibase.Encode(multibase.Base58BTC, append(varint.ToUvarint(uint64(multicodec.X25519Pub)), make([]byte, 31)...))
	require.NoError(t, err)
	_, err = DecodeKey(short)
	require.ErrorIs(t, err, ErrBadWrapKey, "truncated key")
}

// The pinned hybrid wrap-key vector Hilt tests against too: the ML-KEM-1024
// seed is the bytes 0x00..0x3f, the P-384 scalar 7. testdata holds the
// Multikey Hilt publishes at #wrap for it.
const (
	hybridVectorPubSHA256 = "5c2f2f79a3bbef9fa3f7d8d3379d09e54dff56bb423994a01fc45314bdfc7fa4"
	hybridVectorKID       = "zQmeHyz2rJJc5PUS2kAwQPuucQcgKivQMBQgwAonfSh6Vqa"
)

// hybridVectorKey rebuilds the vector's private key from its component form,
// as Hilt does from its vault.
func hybridVectorKey(t *testing.T) hpke.PrivateKey {
	t.Helper()
	seed := make([]byte, 64)
	for i := range seed {
		seed[i] = byte(i)
	}
	scalar := make([]byte, 48)
	scalar[47] = 7
	dk, err := mlkem.NewDecapsulationKey1024(seed)
	require.NoError(t, err, "ML-KEM seed")
	ec, err := ecdh.P384().NewPrivateKey(scalar)
	require.NoError(t, err, "P-384 scalar")
	priv, err := hpke.NewHybridPrivateKey(dk, ec)
	require.NoError(t, err, "NewHybridPrivateKey")
	return priv
}

func hybridVectorMultikey(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("testdata/hybrid_wrap_key.multibase")
	require.NoError(t, err)
	return string(b)
}

func TestDecodeKey_HybridVector(t *testing.T) {
	mb := hybridVectorMultikey(t)
	require.Len(t, "did:key:"+mb, 2289, "did:key length")

	k, err := DecodeKey(mb)
	require.NoError(t, err, "DecodeKey")
	require.Equal(t, KEMMLKEM1024P384, k.KEM, "kem")
	require.Nil(t, k.X25519, "X25519 key set on a hybrid key")
	require.Equal(t, HybridKEMID, k.Hybrid.KEM().ID(), "KEM id")
	sum := sha256.Sum256(k.Hybrid.Bytes())
	require.Equal(t, hybridVectorPubSHA256, hex.EncodeToString(sum[:]), "public key SHA-256")
	require.Equal(t, hybridVectorKID, k.KID, "kid")

	pub := hybridVectorKey(t).PublicKey()
	require.Equal(t, pub.Bytes(), k.Hybrid.Bytes(), "decoded key differs from the vector's")
	require.Equal(t, mb, EncodeHybridPublicKey(pub), "EncodeHybridPublicKey")
	require.Equal(t, hybridVectorKID, HybridKID(pub), "HybridKID")
}

func TestDecodeKey_RejectsBadHybridKeys(t *testing.T) {
	raw := hybridVectorKey(t).PublicKey().Bytes()
	tag := varint.ToUvarint(uint64(HybridPubCode))
	require.Equal(t, []byte{0x80, 0x80, 0xc0, 0x01}, tag, "multicodec varint")
	enc := func(key []byte) string {
		s, err := multibase.Encode(multibase.Base58BTC, append(append([]byte{}, tag...), key...))
		require.NoError(t, err)
		return s
	}
	offCurve := append([]byte{}, raw...)
	offCurve[len(offCurve)-1] ^= 1 // the point's y coordinate, no longer on P-384
	for name, key := range map[string][]byte{
		"short":     raw[:len(raw)-1],
		"long":      append(append([]byte{}, raw...), 0),
		"off curve": offCurve,
	} {
		_, err := DecodeKey(enc(key))
		require.ErrorIs(t, err, ErrBadWrapKey, name)
	}
}
