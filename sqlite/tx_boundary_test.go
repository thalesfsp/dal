package sqlite

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A nil *boundary (no hooks: built without cgo, or not a go-sqlite3
// connection) does nothing and never reports an end.
func TestBoundary_NilIsANoOp(t *testing.T) {
	var b *boundary

	b.arm()
	b.disarm()
	assert.False(t, b.endedBehindOurBack())

	errStmt := errors.New("stmt")
	ran := 0

	require.ErrorIs(t, b.own(true, func() error { ran++; return errStmt }), errStmt)
	require.NoError(t, b.own(false, func() error { ran++; return nil }))
	assert.Equal(t, 2, ran)
}

// The hooks act only between arm and disarm, and only on what WithTx did not
// issue itself.
func TestBoundary_HookDecisions(t *testing.T) {
	b := &boundary{}

	assert.Equal(t, 0, b.commitHook(), "inactive: commits pass")
	b.rollbackHook()
	assert.False(t, b.endedBehindOurBack(), "inactive: rollbacks are not recorded")

	b.arm()
	assert.Equal(t, 1, b.commitHook(), "armed: a commit WithTx did not issue is vetoed")

	require.NoError(t, b.own(true, func() error {
		assert.Equal(t, 0, b.commitHook(), "WithTx's own COMMIT passes")

		return nil
	}))
	assert.Equal(t, 1, b.commitHook(), "the allowance ends with WithTx's COMMIT")

	require.NoError(t, b.own(false, func() error {
		b.rollbackHook()

		return nil
	}))
	assert.False(t, b.endedBehindOurBack(), "WithTx's own ROLLBACK is not an end behind its back")

	b.rollbackHook()
	assert.True(t, b.endedBehindOurBack())

	b.disarm()
	assert.Equal(t, 0, b.commitHook())

	b.arm()
	assert.False(t, b.endedBehindOurBack(), "arm starts clean")
}
