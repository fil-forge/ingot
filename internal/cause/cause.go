// Package cause tags an error with the step of a request that failed, so a
// request that ends in an InternalError can be counted by what broke without
// reading its log line. The tag does not change the error's message, and
// errors.Is and errors.As see through it.
package cause

import "errors"

// Cause is the step of a request an error came from. Its values are the
// reason label of ingot.s3.requests, so the set stays small and fixed.
type Cause string

const (
	// BlobAllocate is the upload service's /blob/add or /stripe/add for a
	// body blob or a stripe's pieces.
	BlobAllocate Cause = "blob_allocate"
	// BlobPut is a body blob's or stripe piece's PUT to its storage
	// provider.
	BlobPut Cause = "blob_put"
	// BlobAccept is the conclude of an uploaded blob or stripe: its /http/put
	// receipt and the /blob/accept or /stripe/accept that follows.
	BlobAccept Cause = "blob_accept"
	// ForgeRead is a read of a catalog block or a body blob from a storage
	// provider, the network read tier.
	ForgeRead Cause = "forge_read"
)

// Tag returns err tagged with c, or nil when err is nil. A tag already in
// err's chain is kept: the step nearest the failure names it.
func Tag(c Cause, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := Of(err); ok {
		return err
	}
	return &tagged{cause: c, err: err}
}

// Of returns the cause err was tagged with, if any.
func Of(err error) (Cause, bool) {
	var t *tagged
	if errors.As(err, &t) {
		return t.cause, true
	}
	return "", false
}

type tagged struct {
	cause Cause
	err   error
}

func (t *tagged) Error() string { return t.err.Error() }

func (t *tagged) Unwrap() error { return t.err }
