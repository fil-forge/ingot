package blockstore

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fil-forge/ingot/internal/cause"
)

func TestForgeTagsAFailedReadAsAForgeRead(t *testing.T) {
	f := newCopiesForge(t, map[string]any{"http://node-a/blob": errors.New("any local error")}, "http://node-a/blob")

	_, err := readAll(t, t.Context(), f)

	got, _ := cause.Of(err)
	require.Equal(t, cause.ForgeRead, got)
}
