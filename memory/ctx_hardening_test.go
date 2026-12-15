package memory

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/storage"
)

func TestMemory_CtxErrEntryCheck(t *testing.T) {
	// Negative: New with pre-canceled ctx fails fast.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := New(canceledCtx)
	require.ErrorIs(t, err, context.Canceled)

	// Positive: New and Create with live ctx succeed.
	mem, err := New(t.Context())
	require.NoError(t, err)

	doc := map[string]string{"hello": "world"}
	id, err := storage.Create(t.Context(), mem, "k1", "t1", doc, nil)
	require.NoError(t, err)
	assert.Equal(t, "k1", id)

	// Negative: Create/Update/Delete/Retrieve/List/Count with pre-canceled ctx fail
	// with context.Canceled and do NOT mutate storage.
	_, err = storage.Create(canceledCtx, mem, "k2", "t1", doc, nil)
	require.ErrorIs(t, err, context.Canceled)

	n, err := storage.Count(t.Context(), mem, "t1", nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n, "pre-canceled Create must not mutate memory storage")

	err = storage.Update(canceledCtx, mem, "k1", "t1", map[string]string{"hello": "mutated"}, nil)
	require.ErrorIs(t, err, context.Canceled)

	got, err := storage.Retrieve[map[string]string](t.Context(), mem, "k1", "t1", nil)
	require.NoError(t, err)
	assert.Equal(t, "world", got["hello"], "pre-canceled Update must not mutate memory storage")

	err = storage.Delete(canceledCtx, mem, "k1", "t1", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = storage.Count(canceledCtx, mem, "t1", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = storage.List[[]map[string]string](canceledCtx, mem, "t1", nil)
	require.ErrorIs(t, err, context.Canceled)
}
