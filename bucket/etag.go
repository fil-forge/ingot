package bucket

import (
	"crypto/md5"
	"hash"
)

// newETagHash returns a fresh MD5 hasher for one body's ETag. Each body gets
// its own crypto/md5 state, hashed on the body's own asyncHash goroutine, so
// concurrent bodies hash on as many cores as they have goroutines and none
// waits on another.
func newETagHash() hash.Hash { return md5.New() }
