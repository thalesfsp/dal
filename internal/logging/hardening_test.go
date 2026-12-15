package logging

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/sypl/v2"
	"github.com/thalesfsp/sypl/v2/fields"
	"github.com/thalesfsp/sypl/v2/level"
	"github.com/thalesfsp/sypl/v2/output"
)

func TestGet_FastGateAndRedaction(t *testing.T) {
	l := Get()
	require.NotNil(t, l)
	assert.True(t, l.FastGateEnabled(), "dal logger must enable sypl fast gate")

	outputs := l.GetOutputs()
	require.NotEmpty(t, outputs)

	procs := outputs[0].GetProcessors()
	var hasRedact bool

	for _, p := range procs {
		if p.GetName() == "Redact" {
			hasRedact = true

			break
		}
	}

	assert.True(t, hasRedact, "dal default output must include processor.Redact")

	// Negative + positive: secrets are redacted while safe fields stay intact.
	t.Setenv("SYPL_LEVEL", "")
	t.Setenv("SYPL_FILTER", "")

	rec, recOut := output.Recorder(level.Debug, procs...)
	testLog := sypl.New("dal-redact-check", recOut)

	testLog.PrintlnWithOptions(
		level.Debug,
		"Authorization: Bearer dal_secret_token_abc password=dal_secret_pw",
		sypl.WithFields(fields.Fields{
			"api_key": "sk-dal-secret-123",
			"adapter": "memory",
		}),
	)

	records := rec.Messages()
	require.Len(t, records, 1)
	assert.NotContains(t, records[0].ProcessedContent, "dal_secret_token_abc")
	assert.NotContains(t, records[0].ProcessedContent, "dal_secret_pw")
	assert.NotContains(t, records[0].ProcessedContent, "sk-dal-secret-123")
	assert.Equal(t, "memory", records[0].Fields["adapter"])
	assert.NotEqual(t, "sk-dal-secret-123", records[0].Fields["api_key"])
}

func TestDebugEnabled(t *testing.T) {
	// Negative: nil logger returns false.
	assert.False(t, DebugEnabled(nil))

	// Negative: logger at Error level with no SYPL_LEVEL/SYPL_FILTER env returns false.
	t.Setenv("SYPL_LEVEL", "")
	t.Setenv("SYPL_FILTER", "")

	_, errOut := output.Recorder(level.Error)
	errLogger := sypl.New("err-only", errOut)
	assert.False(t, DebugEnabled(errLogger))

	// Positive: logger at Debug level returns true.
	_, dbgOut := output.Recorder(level.Debug)
	dbgLogger := sypl.New("dbg-on", dbgOut)
	assert.True(t, DebugEnabled(dbgLogger))

	// Positive: SYPL_LEVEL env override returns true even on Error logger.
	t.Setenv("SYPL_LEVEL", "debug")
	assert.True(t, DebugEnabled(errLogger))
}
