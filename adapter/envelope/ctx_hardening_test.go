package envelope

import (
	"context"
	"expvar"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v4/storage"
	"github.com/thalesfsp/params/v2/count"
)

func TestRun_CtxErrEntryCheck(t *testing.T) {
	// Negative: pre-canceled ctx fails immediately before pre-hook, body, or post-hook.
	success, failure := new(expvar.Int), new(expvar.Int)
	var preCalled, bodyCalled, postCalled bool

	cfg := testConfig(
		t,
		success,
		failure,
		storage.WithPreHook(func(context.Context, storage.IStorage, string, string, any, *count.Count) error {
			preCalled = true

			return nil
		}),
		storage.WithPostHook(func(context.Context, storage.IStorage, string, string, any, *count.Count) error {
			postCalled = true

			return nil
		}),
	)

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	got, err := Run(canceledCtx, cfg, func(context.Context, *count.Count) (Result[int], error) {
		bodyCalled = true

		return Result[int]{Value: 99}, nil
	})

	assert.Zero(t, got)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, preCalled)
	assert.False(t, bodyCalled)
	assert.False(t, postCalled)
	assert.Equal(t, int64(0), success.Value())
	assert.Equal(t, int64(1), failure.Value())

	// Positive: active ctx runs hooks and body normally.
	successOK, failureOK := new(expvar.Int), new(expvar.Int)
	var bodyRan bool

	gotOK, errOK := Run(t.Context(), testConfig(t, successOK, failureOK), func(context.Context, *count.Count) (Result[int], error) {
		bodyRan = true

		return Result[int]{Value: 7}, nil
	})

	require.NoError(t, errOK)
	assert.True(t, bodyRan)
	assert.Equal(t, 7, gotOK)
	assert.Equal(t, int64(1), successOK.Value())
	assert.Equal(t, int64(0), failureOK.Value())
}
