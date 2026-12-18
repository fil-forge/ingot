package s3frontend

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	stripecmds "github.com/fil-forge/libforge/commands/stripe"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"

	msbucket "github.com/fil-forge/ingot/bucket"
	"github.com/fil-forge/ingot/queue/spacequeuelib"
	"github.com/fil-forge/ingot/queue/spaceshardqueue"
	"github.com/fil-forge/ingot/queue/spacestripequeue"
	"github.com/fil-forge/ingot/registry"
	"github.com/fil-forge/ingot/uploader"
)

// stripeWait bounds each wait of these tests for a task another goroutine
// runs.
const stripeWait = 10 * time.Second

// partStripes are the stripes the open upload's part n is recorded as.
func partStripes(t *testing.T, b *Backend, uploadID string, n int) []multihash.Multihash {
	t.Helper()
	parts, err := b.multipart.ListParts(context.Background(), uploadID)
	require.NoError(t, err, "ListParts")
	for _, p := range parts {
		if p.PartNumber == n {
			return p.BlobDigests
		}
	}
	require.FailNow(t, "no such part", "part %d", n)
	return nil
}

// requireStripeReleased drains the releases and checks that stripe was
// removed from the nodes, and that its rows and its encryption parameters
// are gone.
func requireStripeReleased(t *testing.T, b *Backend, mem *testStore, nodes *stripeNodes, stripe multihash.Multihash) {
	t.Helper()
	ctx := context.Background()
	drainReleases(t, b)
	require.Contains(t, nodes.removedStripes(), msbucket.StripeLink(stripe), "/stripe/remove of the stripe")
	_, err := mem.GetEncryptionParams(ctx, mem.bk(), stripe)
	require.ErrorIs(t, err, registry.ErrNotFound, "the encryption parameters under S")
	pieces, err := mem.StripePieces(ctx, mem.bk(), stripe)
	require.NoError(t, err, "stripe pieces")
	require.Empty(t, pieces, "the stripe's piece rows")
	_, err = mem.GetIntent(ctx, mem.bk(), stripe)
	require.ErrorIs(t, err, registry.ErrNotFound, "the stripe's upload intent")
}

// stripeAccepts are the states of the queue-space-stripe.accept tasks queued
// for stripe in the test bucket's space.
func stripeAccepts(t *testing.T, mem *testStore, stripe multihash.Multihash) []string {
	t.Helper()
	tasks, err := mem.queued(context.Background(), spacestripequeue.Name)
	require.NoError(t, err, "queued stripe tasks")
	var states []string
	for _, task := range tasks {
		if task.Subject == spacequeuelib.Subject(mem.bk(), stripe) && task.Action == spacequeuelib.AcceptAction {
			states = append(states, task.State)
		}
	}
	return states
}

// releaseQueues are the queues that hold a release of digest in the test
// bucket's space, run or not, each once.
func releaseQueues(t *testing.T, mem *testStore, digest multihash.Multihash) []string {
	t.Helper()
	tasks, err := mem.queuedSpace(context.Background())
	require.NoError(t, err, "queued space tasks")
	var queues []string
	for _, task := range tasks {
		if task.Subject == spacequeuelib.Subject(mem.bk(), digest) && task.Action == spacequeuelib.ReleaseAction && !slices.Contains(queues, task.Queue) {
			queues = append(queues, task.Queue)
		}
	}
	return queues
}

// waitForPartStates waits until uploadID's parts are in the states want, by
// part number.
func waitForPartStates(t *testing.T, mem *testStore, uploadID string, want map[int]string) {
	t.Helper()
	deadline := time.Now().Add(stripeWait)
	for {
		got := partStates(t, mem, uploadID)
		if maps.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			require.Equal(t, want, got, "part states")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// locatedAt are the piece rows of a stripe the nodes accepted: each piece
// where the nodes' receipt locates it.
func locatedAt(t *testing.T, st *sentStripe) []registry.StripePiece {
	t.Helper()
	var out []registry.StripePiece
	for slot, digest := range st.digests(t) {
		out = append(out, registry.StripePiece{Slot: slot, Digest: digest, Provider: fmt.Sprintf("did:web:node-%d", slot), URL: fmt.Sprintf("https://node-%d.test/%x", slot, digest)})
	}
	return out
}

// notAccepted is the upload service's answer to a conclude of a stripe it
// does not accept.
func notAccepted() error {
	return fmt.Errorf("conclude stripe: %w", uploader.ErrStripeNotAccepted)
}

func TestUploadPartOfAStripedPartAnswersBeforeAnyStripeIsConcludedAndRecordsThePartParked(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")

	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)

	require.NoError(t, err, "UploadPart")
	require.Zero(t, nodes.concluded(), "concludes sent by the time UploadPart answered")
	require.Equal(t, map[int]string{1: registry.PartParked}, partStates(t, mem, uploadID), "part states")
}

func TestUploadPartLeavesNoExpiryOnTheStripeItsPartTakesOver(t *testing.T) {
	b, mem, _ := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")

	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)

	require.NoError(t, err, "UploadPart")
	expiries, err := mem.PendingExpiries(context.Background(), mem.bk(), partStripes(t, b, uploadID, 1)[0])
	require.NoError(t, err, "PendingExpiries")
	require.Empty(t, expiries, "expiries pending on the stripe once the part row holds its reference")
}

func TestAStripedPartIsAcceptedInTheBackgroundByItsStripesAccept(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	storeFor(b).limits.AcceptDelay = 0
	uploadID := mpCreate(t, b, "any-key", "", "")

	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)

	require.NoError(t, err, "UploadPart")
	waitForPartStates(t, mem, uploadID, map[int]string{1: registry.PartAccepted})
	stripe := partStripes(t, b, uploadID, 1)[0]
	require.Equal(t, []string{"succeeded"}, stripeAccepts(t, mem, stripe), "the stripe's accepts")
	pieces, err := mem.StripePieces(context.Background(), mem.bk(), stripe)
	require.NoError(t, err, "stripe pieces")
	require.Equal(t, locatedAt(t, nodes.sent()[0]), pieces)
}

func TestCompleteWaitsForAStripedPartsAccept(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody()}, []int32{1})
	release := nodes.hold()
	t.Cleanup(release)

	done := make(chan error, 1)
	go func() {
		_, err := mpComplete(t, b, "any-key", uploadID, completed, nil)
		done <- err
	}()
	select {
	case <-nodes.entered:
	case err := <-done:
		require.FailNow(t, "Complete returned with no stripe concluded", "err: %v", err)
	case <-time.After(stripeWait):
		require.FailNow(t, "no conclude of the part's stripe started")
	}
	select {
	case err := <-done:
		require.FailNow(t, "Complete returned before the stripe's accept finished", "err: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()

	select {
	case err := <-done:
		require.NoError(t, err, "Complete")
	case <-time.After(stripeWait):
		require.FailNow(t, "Complete did not return once the stripe was accepted")
	}
	require.Equal(t, map[int]string{1: registry.PartAccepted}, partStates(t, mem, uploadID), "part states")
}

func TestCompleteAnswersInvalidPartForAPartWhoseStripeTheUploadServiceDidNotAccept(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody()}, []int32{1})
	nodes.failConcludes(notAccepted())

	_, err := mpComplete(t, b, "any-key", uploadID, completed, nil)

	require.Equal(t, s3err.GetAPIError(s3err.ErrInvalidPart), err)
}

func TestCompleteSucceedsOnceAPartWhoseStripeWasNotAcceptedIsSentAgain(t *testing.T) {
	for name, storeAsReceived := range map[string]bool{
		"under another S, when the part is encrypted":     false,
		"under the same S, when it is stored as received": true,
	} {
		t.Run(name, func(t *testing.T) {
			b, _, nodes := newStripeBackend(t)
			if storeAsReceived {
				setNone(t, b)
			}
			part := codedBody()
			uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{part}, []int32{1})
			nodes.failConcludes(notAccepted())
			_, err := mpComplete(t, b, "any-key", uploadID, completed, nil)
			require.Equal(t, s3err.GetAPIError(s3err.ErrInvalidPart), err, "Complete of the part the upload service did not accept")
			nodes.failConcludes(nil)
			_, err = mpUploadPart(t, b, "any-key", uploadID, 1, part, nil)
			require.NoError(t, err, "UploadPart again")

			_, err = mpComplete(t, b, "any-key", uploadID, completed, nil)

			require.NoError(t, err, "Complete")
			assertObjectTree(t, b, "any-key", part)
		})
	}
}

func TestUploadPartStoresThePartAsAStripeWhenTheRegionCodes(t *testing.T) {
	for name, tc := range map[string]struct {
		size   int
		scheme string
	}{
		"coded from 5 MiB":         {size: 5 << 20, scheme: "/stripe/rs/0"},
		"three copies under 5 MiB": {size: 5<<20 - 1, scheme: "/stripe/copies/0"},
	} {
		t.Run(name, func(t *testing.T) {
			b, mem, nodes := newStripeBackend(t)
			uploadID := mpCreate(t, b, "any-key", "", "")

			_, err := mpUploadPart(t, b, "any-key", uploadID, 1, testBody(tc.size), nil)

			require.NoError(t, err, "UploadPart")
			sent := nodes.sent()
			require.Len(t, sent, 1, "stripes added")
			require.Equal(t, tc.scheme, sent[0].scheme.Key(), "scheme")
			require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")
			require.NoError(t, runAccepts(t, b, uploadID), "accept")
			stripes := partStripes(t, b, uploadID, 1)
			require.Len(t, stripes, 1, "the part's stripes")
			pieces, err := mem.StripePieces(context.Background(), mem.bk(), stripes[0])
			require.NoError(t, err, "stripe pieces")
			require.Len(t, pieces, len(sent[0].slots), "pieces recorded")
			for _, p := range pieces {
				require.NotEmpty(t, p.URL, "piece %d is not located: the stripe was not concluded", p.Slot)
			}
		})
	}
}

func TestCompleteMultipartUploadListsThePartsStripesInTheManifest(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	parts := [][]byte{testBody(5 << 20), testBody(70_000)}

	whole := completeAll(t, b, "any-key", parts, []int32{1, 2})

	sent := nodes.sent()
	require.Len(t, sent, 2, "stripes added")
	body := currentBody(t, b, "any-key")
	require.NotNil(t, body.Stripes, "the manifest lists no stripes")
	require.Empty(t, body.Blobs.Head, "the manifest lists blobs")
	var offsets []int64
	var read []byte
	for i, e := range body.Stripes.Head {
		offsets = append(offsets, e.Offset)
		var rec stripecmds.Record
		require.NoError(t, b.read.Get(context.Background(), bucketSpace(t, b), e.Stripe, &rec), "the catalog block under S of part %d", i+1)
		read = append(read, decryptStripe(t, b, e.Stripe, sent[i].envelope(t), len(parts[i]))...)
	}
	require.Equal(t, []int64{0, 5 << 20}, offsets, "stripe offsets")
	require.True(t, string(whole) == string(read), "the object read back from the stripes' data pieces differs from the parts")
	require.Zero(t, nodes.blobAdds, "blobs added outside a stripe")
	assertObjectTree(t, b, "any-key", whole)
}

func TestCompleteMultipartUploadHashesAPartThatLandedAtAnotherOffsetFromItsStripe(t *testing.T) {
	// The short last part lands first, so its tree is hashed at an offset
	// the first part then proves wrong, and Complete reads it back.
	b, _, _ := newStripeBackend(t)
	parts := [][]byte{testBody(5 << 20), testBody(70_000)}

	whole := completeAll(t, b, "any-key", parts, []int32{2, 1})

	assertObjectTree(t, b, "any-key", whole)
}

func TestAbortMultipartUploadRemovesThePartsStripes(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	bucket, key := "bk", "any-key"
	uploadID := mpCreate(t, b, key, "", "")
	_, err := mpUploadPart(t, b, key, uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	stripe := partStripes(t, b, uploadID, 1)[0]

	require.NoError(t, b.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: &uploadID}), "Abort")

	requireStripeReleased(t, b, mem, nodes, stripe)
}

func TestUploadPartRemovesTheStripesOfThePartItReplaces(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")
	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	replaced := partStripes(t, b, uploadID, 1)[0]

	_, err = mpUploadPart(t, b, "any-key", uploadID, 1, testBody(5<<20+1), nil)

	require.NoError(t, err, "UploadPart again")
	requireStripeReleased(t, b, mem, nodes, replaced)
	require.NotContains(t, nodes.removedStripes(), msbucket.StripeLink(partStripes(t, b, uploadID, 1)[0]), "the new part's stripe was removed")
}

func TestCompleteMultipartUploadRemovesTheStripesOfAPartItLeavesOut(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody(), testBody(70_000)}, []int32{1, 2})
	orphan := partStripes(t, b, uploadID, 2)[0]

	completeUpload(t, b, "any-key", uploadID, completed[:1])

	requireStripeReleased(t, b, mem, nodes, orphan)
	require.Equal(t, []cid.Cid{msbucket.StripeLink(orphan)}, nodes.removedStripes(), "stripes removed")
}

func TestAPartThatGoesIsReleasedOnTheQueueOfItsKind(t *testing.T) {
	bucket, key := "bk", "any-key"
	// Each way a part of an upload of parts 1 and 2 goes, and the part.
	gone := map[string]struct {
		part int
		drop func(t *testing.T, b *Backend, uploadID string, completed []types.CompletedPart)
	}{
		"a part another upload of its number replaces": {part: 1, drop: func(t *testing.T, b *Backend, uploadID string, _ []types.CompletedPart) {
			_, err := mpUploadPart(t, b, key, uploadID, 1, testBody(5<<20+1), nil)
			require.NoError(t, err, "UploadPart again")
		}},
		"a part Complete leaves out": {part: 2, drop: func(t *testing.T, b *Backend, uploadID string, completed []types.CompletedPart) {
			completeUpload(t, b, key, uploadID, completed[:1])
		}},
		"a part of an upload that is aborted": {part: 1, drop: func(t *testing.T, b *Backend, uploadID string, _ []types.CompletedPart) {
			require.NoError(t, b.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: &uploadID}), "Abort")
		}},
	}
	kinds := map[string]struct {
		backend func(t *testing.T) (*Backend, *testStore)
		queue   string
	}{
		"stored as stripes, on queue-space-stripe": {queue: spacestripequeue.Name, backend: func(t *testing.T) (*Backend, *testStore) {
			b, mem, _ := newStripeBackend(t)
			return b, mem
		}},
		"stored as blobs, on queue-space-shard": {queue: spaceshardqueue.Name, backend: func(t *testing.T) (*Backend, *testStore) {
			return newDeferredBackend(t, &parkingUploader{})
		}},
	}
	for goneName, g := range gone {
		for kindName, kind := range kinds {
			t.Run(goneName+", "+kindName, func(t *testing.T) {
				b, mem := kind.backend(t)
				uploadID, completed, _ := uploadAll(t, b, key, [][]byte{codedBody(), testBody(70_000)}, []int32{1, 2})
				digest := partStripes(t, b, uploadID, g.part)[0]

				g.drop(t, b, uploadID, completed)

				require.Equal(t, []string{kind.queue}, releaseQueues(t, mem, digest), "queues holding the part's release")
			})
		}
	}
}

func TestUploadPartWhoseRecordFailsRemovesTheStripesItStored(t *testing.T) {
	mp := &failPutPart{fails: 1}
	b, _, nodes := newStripeBackend(t, func(d *Deps) {
		mp.MultipartStore = d.Multipart
		d.Multipart = mp
	})
	uploadID := mpCreate(t, b, "any-key", "", "")

	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)

	require.Error(t, err, "UploadPart whose part record failed")
	drainReleases(t, b)
	require.Len(t, nodes.removedStripes(), 1, "stripes removed: want the one the part stored")
}

func TestAnExpiredUploadsStripesAreRemoved(t *testing.T) {
	b, mem, nodes := newStripeBackend(t)
	uploadID := mpCreate(t, b, "any-key", "", "")
	_, err := mpUploadPart(t, b, "any-key", uploadID, 1, codedBody(), nil)
	require.NoError(t, err, "UploadPart")
	stripe := partStripes(t, b, uploadID, 1)[0]

	_, err = sweepUploads(context.Background(), b)

	require.NoError(t, err, "the upload's auto-abort")
	requireStripeReleased(t, b, mem, nodes, stripe)
}

func TestUploadPartCopyStoresThePartAsAStripeWhenTheRegionCodes(t *testing.T) {
	b, _, nodes := newStripeBackend(t)
	// A source written before the region coded is a body of blobs.
	k := b.stripeK
	b.stripeK = 0
	src := codedBody()
	putObjV(t, b, "any-source", src)
	b.stripeK = k
	blobAdds := nodes.blobAdds
	uploadID := mpCreate(t, b, "any-key", "", "")

	res, err := upc(t, b, "any-key", uploadID, 1, "bk/any-source", nil)

	require.NoError(t, err, "UploadPartCopy")
	sent := nodes.sent()
	require.Len(t, sent, 1, "stripes added")
	require.Equal(t, "/stripe/rs/0", sent[0].scheme.Key(), "scheme")
	require.Equal(t, blobAdds, nodes.blobAdds, "blobs added outside a stripe by the copy")
	completeUpload(t, b, "any-key", uploadID, []types.CompletedPart{completed(res, 1)})
	e := currentBody(t, b, "any-key").Stripes.Head[0]
	require.True(t, string(src) == string(decryptStripe(t, b, e.Stripe, sent[0].envelope(t), len(src))), "the part read back from the stripe's data pieces differs from the source")
}

func TestUploadPartCopyCopiesFromASourceStoredAsStripes(t *testing.T) {
	b, _, _ := newStripeBackend(t)
	src := codedBody()
	putObjV(t, b, "any-source", src)
	uploadID := mpCreate(t, b, "any-key", "", "")

	res, err := upc(t, b, "any-key", uploadID, 1, "bk/any-source", nil)
	require.NoError(t, err, "UploadPartCopy")
	completeUpload(t, b, "any-key", uploadID, []types.CompletedPart{completed(res, 1)})

	_, got, err := getObjV(t, b, "any-key", "")
	require.NoError(t, err, "GetObject")
	require.True(t, bytes.Equal(src, got), "the copied part differs from its source")
}

func TestCompleteMultipartUploadRefusesPartsStoredBothAsBlobsAndAsStripes(t *testing.T) {
	b, mem, _ := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{codedBody(), testBody(70_000)}, []int32{1, 2})
	// Part 1 as a part recorded before the region coded: a part of blobs.
	_, err := mem.pool.Exec(context.Background(), `UPDATE ingot.multipart_parts SET stripe_records = NULL WHERE upload_id = $1 AND part_number = 1`, uploadID)
	require.NoError(t, err, "seed a part of blobs")

	_, err = mpComplete(t, b, "any-key", uploadID, completed, nil)

	require.Equal(t, s3err.GetAPIError(s3err.ErrInvalidPart), err)
}

func TestCompleteMultipartUploadAnswersServiceUnavailableWhenAPartItReadsBackCannotBeRead(t *testing.T) {
	// The short last part lands first, so Complete reads it back.
	b, _, nodes := newStripeBackend(t)
	uploadID, completed, _ := uploadAll(t, b, "any-key", [][]byte{testBody(5 << 20), testBody(70_000)}, []int32{2, 1})
	nodes.lose(nodes.sent()[0].digests(t)[0])

	_, err := mpComplete(t, b, "any-key", uploadID, completed, nil)

	require.Equal(t, errServiceUnavailable, err)
}
