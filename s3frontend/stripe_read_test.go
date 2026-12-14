package s3frontend

import (
	"bytes"
	"context"
	"io"
	"testing"

	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	msbucket "github.com/fil-forge/ingot/bucket"
)

// A Complete reads a part back when its tree was hashed at the wrong offset.
// These tests read a stripe a PutObject stored, through the opener that read
// uses.

// record is the stripe's encoded record, as the write that sent it keeps it.
func (st *sentStripe) record(t testing.TB) []byte {
	t.Helper()
	var digests []multihash.Multihash
	for _, d := range st.digests(t) {
		digests = append(digests, d)
	}
	rec, err := stripecmds.RecordFor(st.scheme, st.size, digests)
	require.NoError(t, err, "record")
	var raw bytes.Buffer
	require.NoError(t, rec.MarshalCBOR(&raw), "encode the record")
	return raw.Bytes()
}

// putStripe puts body under any-key and returns it as the one stripe it
// was stored as, with the stripe's record.
func putStripe(t *testing.T, b *Backend, nodes *stripeNodes, body []byte) (msbucket.BlobRefs, [][]byte) {
	t.Helper()
	putObjV(t, b, "any-key", body)
	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	var refs msbucket.BlobRefs
	refs.Append(currentBody(t, b, "any-key").Stripes.Head[0].Stripe.Hash(), int64(len(body)))
	return refs, [][]byte{sent[0].record(t)}
}

func TestStripeBodyOpenerReadsARangeOfAStripeFromItsNodes(t *testing.T) {
	for name, tc := range map[string]struct {
		size      int
		plaintext bool
	}{
		"coded":                     {size: 5<<20 + 12345},
		"stored as copies":          {size: 70_000},
		"coded, stored as received": {size: 5<<20 + 12345, plaintext: true},
	} {
		t.Run(name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t)
			if tc.plaintext {
				setNone(t, b)
			}
			body := testBody(tc.size)
			refs, records := putStripe(t, b, nodes, body)
			ctx, space := context.Background(), bucketSpace(t, b)
			start, end := int64(tc.size/3), int64(tc.size-3)

			opener, err := b.stripeBodyOpener(ctx, space, refs, records, tc.plaintext, start, end)
			require.NoError(t, err, "opener")
			rc := msbucket.OpenBodyRange(ctx, opener, space, refs, start, end)
			defer rc.Close()
			got, err := io.ReadAll(rc)

			require.NoError(t, err, "read")
			require.True(t, bytes.Equal(body[start:end+1], got), "the range read back differs from the bytes stored (%d bytes read, %d wanted)", len(got), end-start+1)
		})
	}
}

func TestStripeBodyOpenerFailsTheReadWhenADataPieceCannotBeOpened(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := codedBody()
	refs, records := putStripe(t, b, nodes, body)
	nodes.lose(nodes.sent()[0].digests(t)[1])
	ctx, space := context.Background(), bucketSpace(t, b)

	opener, err := b.stripeBodyOpener(ctx, space, refs, records, false, 0, int64(len(body))-1)
	require.NoError(t, err, "opener")
	rc := msbucket.OpenBodyRange(ctx, opener, space, refs, 0, int64(len(body))-1)
	defer rc.Close()
	_, err = io.ReadAll(rc)

	require.ErrorContains(t, err, "stripe piece 1")
}

func TestStripeBodyOpenerRefusesAStripeItHasNoRecordOf(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	body := codedBody()
	refs, _ := putStripe(t, b, nodes, body)

	_, err := b.stripeBodyOpener(context.Background(), bucketSpace(t, b), refs, nil, false, 0, int64(len(body))-1)

	require.ErrorContains(t, err, "has no record; refusing to read it")
}
