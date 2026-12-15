package registry

import (
	"github.com/fil-forge/ucantone/did"
	"github.com/multiformats/go-multihash"
)

// The writes a queue-space-shard.add records about its blob, for the task
// to commit (Statement).

// IntentPut is the write that upserts the (Space, Digest) intent, as
// IntentStore.PutIntent does.
func IntentPut(in UploadIntent) Statement {
	return Statement{
		`INSERT INTO ingot.upload_intents (space, digest, size, state, bucket)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (space, digest) DO UPDATE
		   SET size       = EXCLUDED.size,
		       state      = EXCLUDED.state,
		       bucket     = EXCLUDED.bucket,
		       updated_at = now()`,
		[]any{in.Space, []byte(in.Digest), in.Size, in.State, nullString(in.Bucket)},
	}
}

// StreamedBlobAccepted is the writes that record a streamed blob's
// acceptance: its location, and its intent marked accepted.
func StreamedBlobAccepted(space did.DID, digest multihash.Multihash, loc BlobLocation) []Statement {
	return []Statement{
		{`INSERT INTO ingot.blob_locations (space, digest, provider, url, size)
		  VALUES ($1, $2, $3, $4, $5)
		  ON CONFLICT (space, digest) DO UPDATE
		    SET provider = EXCLUDED.provider, url = EXCLUDED.url, size = EXCLUDED.size`,
			[]any{space, []byte(digest), loc.Provider, loc.URL, loc.Size}},
		{acceptedIntent, []any{space, []byte(digest)}},
	}
}

// ParkPut is the write that records a part blob's park, as
// ParkStore.PutPark does. A park the space holds already stands: the add
// reads for one first, under the blob's subject.
func ParkPut(p BlobPark) Statement {
	return Statement{
		`INSERT INTO ingot.blob_parks (space, digest, add_task, accept_task, put_invocation, size)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (space, digest) DO NOTHING`,
		[]any{p.Space, []byte(p.Digest), p.AddTask, p.AcceptTask, p.PutInvocation, p.Size},
	}
}

// ParkDeleted is the write that drops the space's park of digest.
func ParkDeleted(space did.DID, digest multihash.Multihash) Statement {
	return Statement{`DELETE FROM ingot.blob_parks WHERE space = $1 AND digest = $2`, []any{space, []byte(digest)}}
}

// ParkOfDeleted is the write that drops the space's park of digest only if
// it is the one addTask made.
func ParkOfDeleted(space did.DID, digest multihash.Multihash, addTask []byte) Statement {
	return Statement{`DELETE FROM ingot.blob_parks WHERE space = $1 AND digest = $2 AND add_task = $3`, []any{space, []byte(digest), addTask}}
}
