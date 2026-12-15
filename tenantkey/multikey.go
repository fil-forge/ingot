package tenantkey

import (
	"crypto/ecdh"
	"crypto/hpke"
	"encoding/binary"
	"fmt"

	"github.com/multiformats/go-multibase"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-multihash"
	"github.com/multiformats/go-varint"
)

const (
	// HybridPubCode is the multicodec that tags a hybrid wrap key in its
	// Multikey form: 0x300000, from the multicodec private-use range (varint
	// bytes 80 80 c0 01). No registered code names an ML-KEM + ECDH hybrid
	// key; only Hilt and Ingot read it.
	HybridPubCode multicodec.Code = 0x300000
	// HybridKEMID is the HPKE KEM identifier of MLKEM1024-P384.
	HybridKEMID uint16 = 0x0051
	// HybridPublicKeySize is the size of an MLKEM1024-P384 public key: the
	// ML-KEM-1024 encapsulation key (1568 bytes) followed by the uncompressed
	// P-384 point (97 bytes).
	HybridPublicKeySize = 1665
)

// DecodeKey decodes a wrap key from its Multikey form: the multibase encoding
// of the key's multicodec varint followed by the raw key bytes (the string
// that also identifies the key's did:key). An x25519-pub key is a KEMX25519
// Key, a HybridPubCode key a KEMMLKEM1024P384 Key, each with its kid. Any
// other type, or a key its type rejects, is ErrBadWrapKey.
func DecodeKey(multikey string) (Key, error) {
	_, data, err := multibase.Decode(multikey)
	if err != nil {
		return Key{}, fmt.Errorf("tenantkey: decode multibase: %w", err)
	}
	code, n, err := varint.FromUvarint(data)
	if err != nil {
		return Key{}, fmt.Errorf("tenantkey: read multicodec: %w", err)
	}
	raw := data[n:]
	switch multicodec.Code(code) {
	case multicodec.X25519Pub:
		pub, err := ecdh.X25519().NewPublicKey(raw)
		if err != nil {
			return Key{}, fmt.Errorf("%w: x25519: %v", ErrBadWrapKey, err)
		}
		return Key{KID: EncodePublicKey(pub), KEM: KEMX25519, X25519: pub}, nil
	case HybridPubCode:
		// NewPublicKey checks the length and that the P-384 point is on the
		// curve.
		pub, err := hpke.MLKEM1024P384().NewPublicKey(raw)
		if err != nil {
			return Key{}, fmt.Errorf("%w: mlkem1024-p384: %v", ErrBadWrapKey, err)
		}
		return Key{KID: HybridKID(pub), KEM: KEMMLKEM1024P384, Hybrid: pub}, nil
	default:
		return Key{}, fmt.Errorf("%w: multicodec %s", ErrBadWrapKey, multicodec.Code(code))
	}
}

// EncodePublicKey returns the canonical Multikey form of an X25519 key
// (base58btc), which is also its recipient kid.
func EncodePublicKey(pub *ecdh.PublicKey) string {
	return encodeMultikey(multicodec.X25519Pub, pub.Bytes())
}

// EncodeHybridPublicKey returns the Multikey form of an MLKEM1024-P384 key,
// as Hilt publishes it at "#wrap": base58btc of HybridPubCode's varint
// followed by the 1665 key bytes. pub must be an MLKEM1024-P384 key.
func EncodeHybridPublicKey(pub hpke.PublicKey) string {
	return encodeMultikey(HybridPubCode, pub.Bytes())
}

// HybridKID returns the recipient kid of an MLKEM1024-P384 key: the base58btc
// multibase of the sha2-256 multihash (0x12 0x20 ‖ digest) over the KEM ID
// (2 bytes, big-endian) followed by the key bytes. Hilt derives the same kid
// for its wrap-key registry. pub must be an MLKEM1024-P384 key.
func HybridKID(pub hpke.PublicKey) string {
	in := binary.BigEndian.AppendUint16(nil, HybridKEMID)
	in = append(in, pub.Bytes()...)
	mh, err := multihash.Sum(in, multihash.SHA2_256, -1)
	if err != nil {
		// SHA2_256 is always registered; Sum fails only on an unknown code.
		panic("tenantkey: sha2-256 multihash: " + err.Error())
	}
	return base58btc(mh)
}

func encodeMultikey(code multicodec.Code, raw []byte) string {
	n := varint.UvarintSize(uint64(code))
	tagged := make([]byte, n+len(raw))
	varint.PutUvarint(tagged, uint64(code))
	copy(tagged[n:], raw)
	return base58btc(tagged)
}

func base58btc(b []byte) string {
	s, err := multibase.Encode(multibase.Base58BTC, b)
	if err != nil {
		// Base58BTC is a registered encoding; Encode fails only on an unknown one.
		panic("tenantkey: base58btc encode: " + err.Error())
	}
	return s
}
