package s3frontend

import (
	"time"

	"golang.org/x/time/rate"
)

// cacheWriteLimiter limits the bytes written into the cache's copies of
// bodies as they stream (Deps.CacheWriteRate, Deps.CacheWriteBurst): a token
// bucket, node-wide, refilled continuously at the rate up to the burst, and
// full at the start. A blob's copy starts only if the bucket holds the
// blob's stored size, which the copy takes and never returns, even if the
// copy is later discarded. Safe for concurrent use. A nil limiter is off and
// admits every blob.
//
// Kept under the cache disk's sustained write rate, the bytes waiting in the
// filesystem's write buffer stay within the burst plus what the filesystem
// holds before it starts writing back, so with the burst sized under the
// filesystem's delay threshold the copies' writes return at memory speed
// and the PUTs teeing into them never wait on the disk. Tokens are taken
// when a blob starts and its bytes reach the file as it streams, so copies
// that stall and then resume together can briefly buffer more than the
// burst. It does not adapt to the disk: the operator sets the rate.
type cacheWriteLimiter struct {
	l   *rate.Limiter
	now func() time.Time
}

// newCacheWriteLimiter returns a limiter of rate bytes a second and burst
// bytes on the clock now, or nil when rate is not positive.
func newCacheWriteLimiter(bytesPerSecond, burst int64, now func() time.Time) *cacheWriteLimiter {
	if bytesPerSecond <= 0 {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	return &cacheWriteLimiter{l: rate.NewLimiter(rate.Limit(bytesPerSecond), int(burst)), now: now}
}

// admit takes n bytes from the bucket and reports true if it holds them;
// otherwise it takes nothing and reports false.
func (c *cacheWriteLimiter) admit(n int64) bool {
	if c == nil {
		return true
	}
	return c.l.AllowN(c.now(), int(n))
}

// tokens returns the bytes the bucket holds now.
func (c *cacheWriteLimiter) tokens() int64 {
	return int64(c.l.TokensAt(c.now()))
}

// refillRate returns the configured refill rate, in bytes a second.
func (c *cacheWriteLimiter) refillRate() int64 {
	return int64(c.l.Limit())
}

// burst returns the configured burst, in bytes.
func (c *cacheWriteLimiter) burst() int64 {
	return int64(c.l.Burst())
}
