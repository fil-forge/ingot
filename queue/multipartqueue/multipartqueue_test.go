package multipartqueue

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/queue/spacequeuelib"
)

func TestAbortTaskEncodesTheAuthorityItCarriesToTheBytesQueuedTasksHold(t *testing.T) {
	// A queue-multipart-upload.abort task's arguments as a task already in
	// the queue holds them: an upload's auto-abort waits there for days.
	const stored = "a2644175746ff56752656c65617365a36b41626f727450726f6f66734b61626f727420636861696e6c52656d6f766550726f6f66734c72656d6f766520636861696e6c53747269706550726f6f66734c73747269706520636861696e"
	task := AbortTask{Auto: true, Release: spacequeuelib.Authority{
		RemoveProofs: []byte("remove chain"), AbortProofs: []byte("abort chain"), StripeProofs: []byte("stripe chain"),
	}}

	var buf bytes.Buffer
	require.NoError(t, task.MarshalCBOR(&buf))

	require.Equal(t, stored, hex.EncodeToString(buf.Bytes()))
}
