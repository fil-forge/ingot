package cause

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

var errUnderlying = errors.New("uploading blob: 502 Bad Gateway")

func TestTagOfNilIsNil(t *testing.T) {
	require.NoError(t, Tag(BlobPut, nil))
}

func TestTagKeepsTheMessage(t *testing.T) {
	require.EqualError(t, Tag(BlobPut, errUnderlying), errUnderlying.Error())
}

func TestTagKeepsTheChain(t *testing.T) {
	require.ErrorIs(t, Tag(BlobPut, errUnderlying), errUnderlying)
}

func TestOfFindsTheTagThroughWrapping(t *testing.T) {
	got, ok := Of(fmt.Errorf("put ingest: %w", Tag(BlobPut, errUnderlying)))
	require.Equal(t, [2]any{BlobPut, true}, [2]any{got, ok})
}

func TestOfAnUntaggedError(t *testing.T) {
	got, ok := Of(errUnderlying)
	require.Equal(t, [2]any{Cause(""), false}, [2]any{got, ok})
}

func TestTagKeepsTheInnerTag(t *testing.T) {
	inner := fmt.Errorf("conclude: %w", Tag(BlobAccept, errUnderlying))
	got, _ := Of(Tag(ForgeRead, inner))
	require.Equal(t, BlobAccept, got)
}
