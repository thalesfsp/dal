package storage_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v4/storage"
	"github.com/thalesfsp/params/v2/count"
	"github.com/thalesfsp/params/v2/create"
	deleteparams "github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/list"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

type secretMockStorage struct {
	*storage.Mock

	SecretToken string
}

func TestMap_RedactsAdapterStructsAndChecksCtx(t *testing.T) {
	const secret = "SUPER_SECRET_CRED_123"
	boom := errors.New("backend failure")

	failing := &secretMockStorage{
		SecretToken: secret,
		Mock: &storage.Mock{
			MockCount: func(context.Context, string, *count.Count, ...storage.Func[*count.Count]) (int64, error) {
				return 0, boom
			},
			MockCreate: func(context.Context, string, string, any, *create.Create, ...storage.Func[*create.Create]) (string, error) {
				return "", boom
			},
			MockDelete: func(context.Context, string, string, *deleteparams.Delete, ...storage.Func[*deleteparams.Delete]) error {
				return boom
			},
			MockList: func(context.Context, string, any, *list.List, ...storage.Func[*list.List]) error {
				return boom
			},
			MockRetrieve: func(context.Context, string, string, any, *retrieve.Retrieve, ...storage.Func[*retrieve.Retrieve]) error {
				return boom
			},
			MockUpdate: func(context.Context, string, string, any, *update.Update, ...storage.Func[*update.Update]) error {
				return boom
			},
		},
	}

	m := storage.Map{"secret-adapter": failing}

	// Negative: errors from 1:N helpers must never format SecretToken into error text.
	_, err := storage.CountFromMany(t.Context(), m, "tbl", nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = storage.CreateIntoMany(t.Context(), m, "id1", "tbl", map[string]any{"k": "v"}, nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = storage.DeleteFromMany(t.Context(), m, "id1", "tbl", nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = storage.ListFromMany[map[string]any](t.Context(), m, "tbl", nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = storage.RetrieveFromMany[map[string]any](t.Context(), m, "id1", "tbl", nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = storage.UpdateIntoMany(t.Context(), m, "id1", "tbl", map[string]any{"k": "v"}, nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	// Negative: pre-canceled ctx fails fast even with empty Map / empty IDs.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = storage.CountFromMany(canceledCtx, storage.Map{}, "tbl", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = storage.DeleteMany(canceledCtx, failing, "tbl", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = storage.RetrieveMany[string](canceledCtx, failing, "tbl", nil)
	require.ErrorIs(t, err, context.Canceled)

	// Positive: healthy Map succeeds.
	healthy := &storage.Mock{
		MockCount: func(context.Context, string, *count.Count, ...storage.Func[*count.Count]) (int64, error) {
			return 42, nil
		},
	}

	counts, err := storage.CountFromMany(t.Context(), storage.Map{"ok": healthy}, "tbl", nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{42}, counts)
}
