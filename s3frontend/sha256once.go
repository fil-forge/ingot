package s3frontend

import (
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

// payloadSHA256 returns the reader versitygw's SigV4 middleware hashes a
// header-signed request's payload with, when that reader is the body the
// backend was handed; nil otherwise. A presigned request, one with a
// Content-MD5 (whose reader is stacked on top) and an aws-chunked one have
// none here, and hash as they did. Its Sum is the hex SHA-256 of the bytes
// read through it so far, whether or not its own check passes.
func payloadSHA256(body io.Reader) *utils.HashReader {
	hr, ok := body.(*utils.HashReader)
	if !ok || hr.Type() != utils.HashTypeSha256Hex {
		return nil
	}
	return hr
}

// bodySHA256 yields the raw SHA-256 of a body once the reader computing it
// has reported the body's end, and nil before.
type bodySHA256 func() []byte

// endSum reads r and records whether it reported the end of the body. sum is
// the raw digest of what r has yielded.
type endSum struct {
	r     io.Reader
	sum   func() []byte
	ended bool
}

func (e *endSum) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	// errors.Is, as exactReader tests for the end: an end it accepts is one
	// this records.
	if errors.Is(err, io.EOF) {
		e.ended = true
	}
	return n, err
}

// digest is the endSum's bodySHA256.
func (e *endSum) digest() []byte {
	if !e.ended {
		return nil
	}
	return e.sum()
}

// payloadEnd records the end of r, the body read through payload, whose
// SHA-256 it then yields.
func payloadEnd(r io.Reader, payload *utils.HashReader) *endSum {
	return &endSum{r: r, sum: func() []byte { return hexSum(payload.Sum()) }}
}

// checksumEnd records the end of hr, a SHA256 checksum reader, whose sum it
// then yields.
func checksumEnd(hr *utils.HashReader) *endSum {
	return &endSum{r: hr, sum: func() []byte { return base64Sum(hr.Sum()) }}
}

func hexSum(s string) []byte {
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

// sha256Check is the SHA256 checksum reader of a body the signed-payload
// check already hashes: it stands where utils.NewHashReader(r, expected,
// HashTypeSha256) would, and answers as that reader does, from the payload
// reader's sum instead of a hash of its own. r is the body above payload.
type sha256Check struct {
	r        io.Reader
	payload  *utils.HashReader
	expected string // base64; "" computes without checking
	got      string // base64, once r has reported the end
	raw      []byte
}

func newSHA256Check(r io.Reader, payload *utils.HashReader, expected string) *sha256Check {
	return &sha256Check{r: r, payload: payload, expected: expected}
}

func (c *sha256Check) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	// errors.Is, as HashReader and exactReader test for the end: a wrapped
	// EOF that exactReader accepts as the end of the body is checked too,
	// rather than passed through unchecked. Any other error passes through,
	// as HashReader passes it: the signed-payload check's own mismatch is
	// one.
	if errors.Is(err, io.EOF) {
		raw := hexSum(c.payload.Sum())
		if len(raw) == 0 {
			return n, fmt.Errorf("s3frontend: payload SHA-256 %q is not hex", c.payload.Sum())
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
func (c *sha256Check) Sum() string { return c.got }

// digest is the sha256Check's bodySHA256.
func (c *sha256Check) digest() []byte { return c.raw }

// checksumReader is a body's checksum reader: a utils.HashReader, or a
// sha256Check standing in for one.
type checksumReader interface {
	io.Reader
	Sum() string
}

// sha256Readers wraps r, the body above payload (nil when the request has
// none), in the checksum reader of hashType and expected that the request
// asks for, as utils.NewHashReader would, and returns the body's SHA-256
// source: nil where none of the readers hashes it. A SHA256 checksum over a
// signed payload reads the payload's sum; a body with no SHA256 checksum
// reader takes the payload's sum as its source, and one with no signed
// payload takes its own SHA256 checksum reader's. The reader returned is the
// body to read.
func sha256Readers(r io.Reader, payload *utils.HashReader, hashType utils.HashType, expected string) (checksumReader, io.Reader, bodySHA256, error) {
	if hashType == utils.HashTypeSha256 && payload != nil {
		c := newSHA256Check(r, payload, expected)
		return c, c, c.digest, nil
	}
	var src bodySHA256
	if payload != nil {
		e := payloadEnd(r, payload)
		r, src = e, e.digest
	}
	hr, err := utils.NewHashReader(r, expected, hashType)
	if err != nil {
		return nil, nil, nil, err
	}
	if hashType == utils.HashTypeSha256 {
		e := checksumEnd(hr)
		return hr, e, e.digest, nil
	}
	return hr, hr, src, nil
}
