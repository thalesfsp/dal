package storage_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/memory"
	"github.com/thalesfsp/dal/v3/storage"
)

// transactionerStorage is an IStorage that also implements ITransactioner.
type transactionerStorage struct {
	storage.IStorage

	gotOpts *storage.TxOptions
	err     error
}

func (s *transactionerStorage) WithTx(
	ctx context.Context,
	opts *storage.TxOptions,
	fn func(ctx context.Context, tx storage.Tx) error,
) error {
	s.gotOpts = opts

	if s.err != nil {
		return s.err
	}

	return fn(ctx, nil)
}

func TestWithTx_UnsupportedStorageReturnsErrTxUnsupported(t *testing.T) {
	mem, err := memory.New(t.Context())
	require.NoError(t, err)

	called := false
	err = storage.WithTx(t.Context(), mem, nil, func(context.Context, storage.Tx) error {
		called = true

		return nil
	})

	require.ErrorIs(t, err, storage.ErrTxUnsupported)
	assert.False(t, called, "fn must not run on a storage without transactions")
}

func TestWithTx_DelegatesToTransactioner(t *testing.T) {
	opts := &storage.TxOptions{ReadOnly: true}
	s := &transactionerStorage{}

	called := false
	require.NoError(t, storage.WithTx(t.Context(), s, opts, func(context.Context, storage.Tx) error {
		called = true

		return nil
	}))
	assert.True(t, called)
	assert.Same(t, opts, s.gotOpts)

	wantErr := errors.New("adapter failed")
	s.err = wantErr
	require.ErrorIs(t, storage.WithTx(t.Context(), s, nil, func(context.Context, storage.Tx) error { return nil }), wantErr)
}

func TestConstraintError_IsAsUnwrap(t *testing.T) {
	driverErr := errors.New("driver: duplicate key")
	ce := &storage.ConstraintError{Kind: storage.ErrUniqueViolation, Constraint: "users_pkey", Err: driverErr}

	wrapped := errors.Join(errors.New("context"), ce)

	assert.ErrorIs(t, wrapped, storage.ErrUniqueViolation)
	assert.NotErrorIs(t, wrapped, storage.ErrForeignKeyViolation)
	assert.ErrorIs(t, wrapped, driverErr, "driver error must stay reachable")

	var got *storage.ConstraintError
	require.ErrorAs(t, wrapped, &got)
	assert.Equal(t, "users_pkey", got.Constraint)
	assert.Equal(t, `unique constraint violation (constraint "users_pkey"): driver: duplicate key`, ce.Error())

	noName := &storage.ConstraintError{Kind: storage.ErrCheckViolation, Err: driverErr}
	assert.Equal(t, "check constraint violation: driver: duplicate key", noName.Error())

	noKind := &storage.ConstraintError{Err: driverErr}
	assert.False(t, noKind.Is(nil), "a nil Kind must not match a nil target")
}

func TestErrNoRows_MatchesBothSentinels(t *testing.T) {
	wrapped := fmt.Errorf("get: %w", storage.ErrNoRows)

	assert.ErrorIs(t, wrapped, storage.ErrNoRows)
	assert.ErrorIs(t, wrapped, sql.ErrNoRows, "callers using database/sql's sentinel keep working")
	assert.Equal(t, sql.ErrNoRows.Error(), storage.ErrNoRows.Error())

	assert.NotErrorIs(t, sql.ErrNoRows, storage.ErrNoRows, "a raw driver no-rows is not the typed one")
	assert.NotErrorIs(t, errors.New("syntax error"), storage.ErrNoRows)
	assert.NotErrorIs(t, context.Canceled, storage.ErrNoRows)
}

func TestRetryableSentinels_AreDistinct(t *testing.T) {
	assert.NotErrorIs(t, storage.ErrDeadlock, storage.ErrSerializationFailure)
	assert.NotErrorIs(t, storage.ErrSerializationFailure, storage.ErrDeadlock)
	assert.NotErrorIs(t, storage.ErrDeadlock, storage.ErrUniqueViolation)
}

func TestErrTxAborted_MatchesSQLErrTxDone(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", storage.ErrTxAborted)
	require.ErrorIs(t, err, storage.ErrTxAborted)
	require.ErrorIs(t, err, sql.ErrTxDone)
	assert.NotErrorIs(t, storage.ErrTxAborted, storage.ErrTxControlStatement)
	assert.NotEmpty(t, storage.ErrTxAborted.Error())
}
