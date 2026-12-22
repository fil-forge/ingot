package s3frontend

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/versitygw/s3api/utils"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

// A PutObject or UploadPart body is hashed with SHA-256 by the signed-payload
// check, by an x-amz-checksum-sha256 check and for the blob digest. These
// tests pin that one pass serves all three where they cover the same bytes,
// that each check still fails the request with today's error, and that the
// blob digest is computed on its own wherever it covers other bytes.

// signedBody is body as versitygw's SigV4 middleware hands it to the backend
// for a header-signed request whose X-Amz-Content-Sha256 is payloadHex.
func signedBody(t *testing.T, body io.Reader, payloadHex string) io.Reader {
	t.Helper()
	hr, err := utils.NewHashReader(body, payloadHex, utils.HashTypeSha256Hex)
	require.NoError(t, err)
	return hr
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// digestSources is the ingot.blob.digest_source of each blob.stream span in
// tree: "body" when the blob's digest is the body's SHA-256 as the request's
// own check computed it, "stream" when the blob was hashed on its own.
func digestSources(tree *spanTree) []string {
	var out []string
	for _, sp := range tree.spans {
		if sp.Name() != "blob.stream" {
			continue
		}
		src := ""
		for _, kv := range sp.Attributes() {
			if kv.Key == "ingot.blob.digest_source" {
				src = kv.Value.AsString()
			}
		}
		out = append(out, src)
	}
	return out
}

// newSHA256Backend is a streaming backend whose bucket "bk" stores bodies
// as received, unless encrypted is set.
func newSHA256Backend(t *testing.T, encrypted bool) (*Backend, *streamingUploader) {
	t.Helper()
	su := newStreamingUploader()
	b, _ := newStreamingBackend(t, su)
	if !encrypted {
		setNone(t, b)
	}
	return b, su
}

type sha256Put struct {
	body     io.Reader
	declared int64
	checksum *string
}

func putSHA256(t *testing.T, ctx context.Context, b *Backend, key string, p sha256Put) (s3response.PutObjectOutput, error) {
	t.Helper()
	bucket := "bk"
	return b.PutObject(ctx, s3response.PutObjectInput{Bucket: &bucket, Key: &key, Body: p.body, ContentLength: &p.declared, ChecksumSHA256: p.checksum})
}

// requireStoredAsSent checks that every blob the provider was sent was
// concluded under the SHA-256 of the bytes it received, and returns those
// bytes, in order.
func requireStoredAsSent(t *testing.T, su *streamingUploader) [][]byte {
	t.Helper()
	require.Len(t, su.concluded, len(su.started), "every streamed blob is concluded")
	var out [][]byte
	for i, sb := range su.started {
		sent := su.puts[sb.AddTask]
		require.Equal(t, multihash.Multihash(mustSum(sent)), su.concluded[i].Digest, "blob %d is concluded under the digest of the bytes its provider got", i)
		out = append(out, sent)
	}
	return out
}

func requireNotStored(t *testing.T, b *Backend, su *streamingUploader, key string) {
	t.Helper()
	bucket := "bk"
	_, err := b.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: &bucket, Key: &key})
	require.Equal(t, s3err.GetAPIError(s3err.ErrNoSuchKey), err, "nothing is committed")
	require.Empty(t, su.concluded, "nothing is concluded")
	require.Len(t, su.aborted, len(su.started), "every allocation is aborted")
}

func TestPutObjectSHA256_SignedWithChecksumHashesOnce(t *testing.T) {
	b, su := newSHA256Backend(t, false)
	data := testBody(100 << 10)
	ck := sha256B64(data)

	var out s3response.PutObjectOutput
	tree := traceOp(t, func(ctx context.Context) {
		var err error
		out, err = putSHA256(t, ctx, b, "k", sha256Put{body: signedBody(t, bytes.NewReader(data), sha256Hex(data)), declared: int64(len(data)), checksum: &ck})
		require.NoError(t, err)
	})

	require.Equal(t, []string{"body"}, digestSources(tree), "the blob digest is the body's SHA-256 from the payload check")
	require.NotNil(t, out.ChecksumSHA256)
	require.Equal(t, ck, *out.ChecksumSHA256)
	md5sum := md5.Sum(data)
	require.Equal(t, `"`+hex.EncodeToString(md5sum[:])+`"`, out.ETag)
	_, _, headSHA, _ := headChecksum(t, b, "k")
	require.NotNil(t, headSHA)
	require.Equal(t, ck, *headSHA)
	sent := requireStoredAsSent(t, su)
	require.Equal(t, [][]byte{data}, sent)
	require.Equal(t, []multihash.Multihash{mustSum(data)}, blobDigestsOf(t, b, "k", ""))
	require.Equal(t, data, getFrom(t, b, "bk", "k"))
}

func TestPutObjectSHA256_FailuresAreTodays(t *testing.T) {
	data := testBody(64 << 10)
	good, bad := sha256Hex(data), sha256Hex([]byte("other"))
	goodCk, badCk := sha256B64(data), sha256B64([]byte("other"))
	sha256Mismatch := s3err.ContentSHA256MismatchError{}
	for _, tc := range []struct {
		name    string
		body    func(t *testing.T) io.Reader
		ck      string
		wantCSM bool
	}{
		{"wrong payload hash", func(t *testing.T) io.Reader { return signedBody(t, bytes.NewReader(data), bad) }, goodCk, true},
		{"wrong checksum", func(t *testing.T) io.Reader { return signedBody(t, bytes.NewReader(data), good) }, badCk, false},
		{"both wrong", func(t *testing.T) io.Reader { return signedBody(t, bytes.NewReader(data), bad) }, badCk, true},
		{"truncated body", func(t *testing.T) io.Reader {
			return signedBody(t, io.MultiReader(bytes.NewReader(data[:len(data)/2]), iotestErrReader{io.ErrUnexpectedEOF}), good)
		}, goodCk, true},
		{"unsigned, wrong checksum", func(*testing.T) io.Reader { return bytes.NewReader(data) }, badCk, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, su := newSHA256Backend(t, false)
			_, err := putSHA256(t, context.Background(), b, "k", sha256Put{body: tc.body(t), declared: int64(len(data)), checksum: &tc.ck})
			if tc.wantCSM {
				require.ErrorAs(t, err, &sha256Mismatch)
			} else {
				require.Equal(t, s3err.GetChecksumBadDigestErr(types.ChecksumAlgorithmSha256), err)
			}
			requireNotStored(t, b, su, "k")
		})
	}

	t.Run("zero bytes, wrong checksum", func(t *testing.T) {
		b, su := newSHA256Backend(t, false)
		_, err := putSHA256(t, context.Background(), b, "k", sha256Put{body: signedBody(t, bytes.NewReader(nil), sha256Hex(nil)), checksum: &badCk})
		require.Equal(t, s3err.GetChecksumBadDigestErr(types.ChecksumAlgorithmSha256), err)
		requireNotStored(t, b, su, "k")
	})
}

// iotestErrReader returns err on every read.
type iotestErrReader struct{ err error }

func (r iotestErrReader) Read([]byte) (int, error) { return 0, r.err }

func TestPutObjectSHA256_DigestSources(t *testing.T) {
	data := testBody(100 << 10)
	ck := sha256B64(data)
	for _, tc := range []struct {
		name      string
		encrypted bool
		size      int
		signed    bool
		checksum  bool
		want      string
	}{
		{"unsigned with checksum", false, len(data), false, true, "body"},
		{"signed without checksum", false, len(data), true, false, "body"},
		{"unsigned without checksum", false, len(data), false, false, "stream"},
		{"encrypted bucket", true, len(data), true, true, "stream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, su := newSHA256Backend(t, tc.encrypted)
			p := sha256Put{body: bytes.NewReader(data), declared: int64(len(data))}
			if tc.signed {
				p.body = signedBody(t, p.body, sha256Hex(data))
			}
			if tc.checksum {
				p.checksum = &ck
			}
			var out s3response.PutObjectOutput
			tree := traceOp(t, func(ctx context.Context) {
				var err error
				out, err = putSHA256(t, ctx, b, "k", p)
				require.NoError(t, err)
			})
			require.Equal(t, []string{tc.want}, digestSources(tree))
			sent := requireStoredAsSent(t, su)
			if tc.encrypted {
				require.NotEqual(t, multihash.Multihash(mustSum(data)), su.concluded[0].Digest, "an encrypted blob is named by its envelope's digest")
				require.NotEqual(t, data, sent[0])
			} else {
				require.Equal(t, [][]byte{data}, sent)
			}
			if tc.checksum {
				require.Equal(t, ck, *out.ChecksumSHA256)
			} else {
				require.Nil(t, out.ChecksumSHA256)
				require.NotNil(t, out.ChecksumCRC64NVME, "the default checksum is stored")
			}
			require.Equal(t, data, getFrom(t, b, "bk", "k"))
		})
	}

	t.Run("a body of several blobs hashes each blob", func(t *testing.T) {
		b, su := newSHA256Backend(t, false)
		big := testBody(2*streamBlobCeiling + 1000)
		bigCk := sha256B64(big)
		tree := traceOp(t, func(ctx context.Context) {
			_, err := putSHA256(t, ctx, b, "k", sha256Put{body: signedBody(t, bytes.NewReader(big), sha256Hex(big)), declared: int64(len(big)), checksum: &bigCk})
			require.NoError(t, err)
		})
		require.Equal(t, []string{"stream", "stream", "stream"}, digestSources(tree))
		sent := requireStoredAsSent(t, su)
		require.Equal(t, big, bytes.Join(sent, nil))
		require.Equal(t, big, getFrom(t, b, "bk", "k"))
	})
}

func TestUploadPartSHA256_HashesOnce(t *testing.T) {
	data := testBody(100 << 10)
	ck := sha256B64(data)
	for _, tc := range []struct {
		name     string
		sessAlgo types.ChecksumAlgorithm
		checksum bool
	}{
		{"SHA256 session", types.ChecksumAlgorithmSha256, true},
		{"SHA256 part checksum, session declares none", "", true},
		{"no checksum", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, su := newSHA256Backend(t, false)
			uploadID := mpCreate(t, b, "k", tc.sessAlgo, "")
			var out *s3.UploadPartOutput
			tree := traceOp(t, func(context.Context) {
				var err error
				out, err = mpUploadPart(t, b, "k", uploadID, 1, data, func(in *s3.UploadPartInput) {
					in.Body = signedBody(t, bytes.NewReader(data), sha256Hex(data))
					if tc.checksum {
						in.ChecksumSHA256 = &ck
					}
				})
				require.NoError(t, err)
			})
			require.Equal(t, []string{"body"}, digestSources(tree))
			if tc.checksum {
				require.NotNil(t, out.ChecksumSHA256)
				require.Equal(t, ck, *out.ChecksumSHA256)
			}
			require.Equal(t, data, su.puts[su.started[0].AddTask])
			parts, err := b.multipart.ListParts(context.Background(), uploadID)
			require.NoError(t, err)
			require.Len(t, parts, 1)
			require.Equal(t, []multihash.Multihash{mustSum(data)}, parts[0].BlobDigests)
			if tc.sessAlgo != "" {
				require.Equal(t, ck, parts[0].Checksum)
			}
		})
	}

	t.Run("a wrong part checksum is a BadDigest", func(t *testing.T) {
		b, _ := newSHA256Backend(t, false)
		uploadID := mpCreate(t, b, "k", types.ChecksumAlgorithmSha256, "")
		bad := sha256B64([]byte("other"))
		_, err := mpUploadPart(t, b, "k", uploadID, 1, data, func(in *s3.UploadPartInput) {
			in.Body = signedBody(t, bytes.NewReader(data), sha256Hex(data))
			in.ChecksumSHA256 = &bad
		})
		require.Equal(t, s3err.GetChecksumBadDigestErr(types.ChecksumAlgorithmSha256), err)
		parts, err := b.multipart.ListParts(context.Background(), uploadID)
		require.NoError(t, err)
		require.Empty(t, parts)
	})
}

// TestSHA256Readers_SignedPayloadChecksumIsShared pins the saving itself: a
// SHA256 checksum over a signed payload is answered from the payload check's
// sum, so an ordinary utils.HashReader here (a second SHA-256 pass) fails it.
// The end-to-end tests above pass either way, since both readers report the
// same digest.
func TestSHA256Readers_SignedPayloadChecksumIsShared(t *testing.T) {
	data := testBody(4 << 10)
	signed := signedBody(t, bytes.NewReader(data), sha256Hex(data))
	sigv4 := sigv4SHA256(signed)
	require.NotNil(t, sigv4)

	ck, body, sum, err := sha256Readers(signed, sigv4, utils.HashTypeSha256, sha256B64(data))
	require.NoError(t, err)
	require.IsType(t, &sharedSHA256{}, ck, "the checksum reader must read the SigV4 check's sum, not hash again")

	_, err = io.Copy(io.Discard, body)
	require.NoError(t, err)
	require.Equal(t, sha256B64(data), ck.Sum())
	want := sha256.Sum256(data)
	require.Equal(t, want[:], sum())
}
