package spaceshardqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/fil-forge/libforge/taskrunner"
	"github.com/fil-forge/libforge/testutil"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/registry"
)

// A subject parses back to the space and digest it was made from, and falls
// under its space's pattern.
func TestSubjectRoundTrips(t *testing.T) {
	space := testutil.RandomDID(t)
	digest := multihash.Multihash([]byte{0x12, 0x02, 0xab, 0xcd})
	subject := Subject(space, digest)
	gotSpace, gotDigest, err := ParseSubject(subject)
	require.NoError(t, err, "ParseSubject(%q)", subject)
	require.Equal(t, space, gotSpace, "ParseSubject(%q) space", subject)
	require.Equal(t, digest, gotDigest, "ParseSubject(%q) digest", subject)
	pattern := SpaceSubjects(space)
	require.True(t, strings.HasPrefix(subject, strings.TrimSuffix(pattern, "*")), "subject %q is not under its space's pattern %q", subject, pattern)
	for _, bad := range []string{"no-digest", space.String() + "/not-hex", "not-a-did/abcd"} {
		_, _, err = ParseSubject(bad)
		assert.Error(t, err, "ParseSubject(%q)", bad)
	}
}

func TestOwedSpecsQueueEachReleaseOnItsKindsQueueWithOnlyItsKindsChains(t *testing.T) {
	space := testutil.RandomDID(t)
	digest := multihash.Multihash([]byte{0x12, 0x02, 0xab, 0xcd})
	at := time.Now()
	// The authority a request captures holds the chains of both kinds.
	captured := ReleaseTask{RemoveProofs: []byte("remove chain"), AbortProofs: []byte("abort chain"), StripeProofs: []byte("stripe chain")}
	for _, tc := range []struct {
		name      string
		stripe    bool
		wantQueue string
		wantArgs  ReleaseTask
	}{
		{"a stripe's release", true, StripeName, ReleaseTask{StripeProofs: []byte("stripe chain")}},
		{"a blob's release", false, Name, ReleaseTask{RemoveProofs: []byte("remove chain"), AbortProofs: []byte("abort chain")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owed := registry.CommitWrites{Releases: []registry.BlobRelease{{Space: space, Digest: digest, At: at, Stripe: tc.stripe}}}

			specs, err := OwedSpecs(owed, captured)

			require.NoError(t, err)
			require.Len(t, specs, 1)
			args, err := releaseTaskFrom(taskrunner.Task{Args: specs[0].Args})
			require.NoError(t, err)
			require.Equal(t, tc.wantArgs, args)
			require.Equal(t, taskrunner.Spec{
				Queue:     tc.wantQueue,
				Subject:   Subject(space, digest),
				Action:    ReleaseAction,
				Args:      specs[0].Args,
				NotBefore: &at,
				Replace:   true,
			}, specs[0])
		})
	}
}
