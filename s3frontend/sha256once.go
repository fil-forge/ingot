package s3frontend

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fil-forge/versitygw/s3api/utils"
	"github.com/fil-forge/versitygw/s3err"
)

// A PutObject or UploadPart body can need its SHA-256 three times: for
// versitygw's check of a header-signed request's X-Amz-Content-Sha256, for
// an x-amz-checksum-sha256 (or a SHA256 checksum algorithm), and for the
// digest of a blob stored as received. Where those cover the same bytes, the
// body is hashed once and every check reads that one sum. Every sum used is
// computed over the bytes Ingot read; a value the request carries is only
// ever compared against one.

// sigv4SHA256 returns the raw SHA-256 of the bytes read so far through the
// reader versitygw's SigV4 middleware checks a header-signed request's
// signed payload with, when that reader is the body the backend was handed;
// nil otherwise. It must be called on the body before anything wraps it. A
// presigned request, one with a Content-MD5 (whose reader is stacked on top)
// and an aws-chunked one have none here, and hash as they did. The sum is
// the bytes' hash whether or not the signed-payload check passes.
func sigv4SHA256(body io.Reader) bodySHA256 {
	hr, ok := body.(*utils.HashReader)
	if !ok || hr.Type() != utils.HashTypeSha256Hex {
		return nil
	}
	return func() []byte { return decodeHexSum(hr.Sum()) }
}

// bodySHA256 yields the raw SHA-256 of a body. The source handed to
// splitBody yields nil until the body has been read to its end (see
// sharedSHA256), so a partial sum never becomes a blob digest;
// sigv4SHA256's yields the running sum, and is only ever read through a
// sharedSHA256.
type bodySHA256 func() []byte

func decodeHexSum(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil
	}
	return b
}

func base64Sum(s string) []byte {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil
	}
	return b
}

// sharedSHA256 passes a body through unchanged and, when r reports the
// body's end, takes the body's SHA-256 from sum, a reader that already
// hashes those bytes, instead of hashing them again. With expected set (a
// base64 SHA256 checksum) it checks the body as utils.NewHashReader(r,
// expected, HashTypeSha256) would, with the same BadDigest error on the same
// read. Until the end it reports no digest, so a partial sum never becomes a
// blob digest.
type sharedSHA256 struct {
	r        io.Reader
	sum      bodySHA256 // the running raw SHA-256 of the bytes r has yielded
	expected string     // base64; "" checks nothing
	got      string     // base64, once r has reported the end
	raw      []byte
}

func (c *sharedSHA256) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	// errors.Is, as HashReader and exactReader test for the end: a wrapped
	// EOF that exactReader accepts as the end of the body is checked too,
	// rather than passed through unchecked. Any other error passes through,
	// as HashReader passes it: the signed-payload check's own mismatch is
	// one. The check repeats on every end read, so a read after a mismatch
	// fails again.
	if errors.Is(err, io.EOF) {
		raw := c.sum()
		if len(raw) != sha256.Size {
			return n, fmt.Errorf("s3frontend: body SHA-256 is %d bytes, want %d", len(raw), sha256.Size)
		}
		c.raw, c.got = raw, base64.StdEncoding.EncodeToString(raw)
		if c.expected != "" && c.got != c.expected {
			return n, s3err.GetChecksumBadDigestErr(types.ChecksumAlgorithmSha256)
		}
	}
	return n, err
}

// Sum is the base64 SHA-256 of the body once it has been read to its end,
// and "" before.
func (c *sharedSHA256) Sum() string { return c.got }

// digest is the sharedSHA256's bodySHA256: nil until the body's end.
func (c *sharedSHA256) digest() []byte { return c.raw }

// checksumReader is a body's checksum reader: a utils.HashReader, or a
// sharedSHA256 standing in for one.
type checksumReader interface {
	io.Reader
	Sum() string
}

// sha256Readers wraps r, the body, in the checksum reader of hashType and
// expected that the request asks for, and returns the reader to read the
// body through and the body's SHA-256 source (nil where nothing on the path
// hashes it). sigv4 is the SigV4 check's running sum of r (see
// sigv4SHA256), nil when the request has none. Whatever the case, the body
// is hashed with SHA-256 at most once:
//
//   - signed, SHA256 checksum: one sharedSHA256 over sigv4 is the checksum
//     reader and the digest source;
//   - signed, another or no checksum: a sharedSHA256 over sigv4 sits under
//     that checksum's reader and is the digest source;
//   - unsigned, SHA256 checksum: the checksum's own reader hashes the body,
//     and a sharedSHA256 over it is the digest source;
//   - otherwise: the checksum's reader alone; the blob hashes itself.
func sha256Readers(r io.Reader, sigv4 bodySHA256, hashType utils.HashType, expected string) (checksumReader, io.Reader, bodySHA256, error) {
	switch {
	case sigv4 != nil && hashType == utils.HashTypeSha256:
		c := &sharedSHA256{r: r, sum: sigv4, expected: expected}
		return c, c, c.digest, nil
	case sigv4 != nil:
		c := &sharedSHA256{r: r, sum: sigv4}
		hr, err := utils.NewHashReader(c, expected, hashType)
		if err != nil {
			return nil, nil, nil, err
		}
		return hr, hr, c.digest, nil
	case hashType == utils.HashTypeSha256:
		hr, err := utils.NewHashReader(r, expected, hashType)
		if err != nil {
			return nil, nil, nil, err
		}
		c := &sharedSHA256{r: hr, sum: func() []byte { return base64Sum(hr.Sum()) }}
		return hr, c, c.digest, nil
	default:
		hr, err := utils.NewHashReader(r, expected, hashType)
		if err != nil {
			return nil, nil, nil, err
		}
		return hr, hr, nil, nil
	}
}
