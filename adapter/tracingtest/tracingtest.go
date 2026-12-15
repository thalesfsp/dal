package tracingtest

import (
	"context"
	"sync"
	"testing"

	"github.com/thalesfsp/dal/v4/tracing"
)

// SpanRecord captures one started and ended span.
type SpanRecord struct {
	StorageType string
	Adapter     string
	Operation   string
}

// Payloads mirrors the span and transaction payload slices asserted by envelope
// tests without requiring go.elastic.co/apm.
type Payloads struct {
	Spans        []SpanRecord
	Transactions []SpanRecord
}

// RecordingTracer records spans and errors in memory for unit tests.
type RecordingTracer struct {
	mu           sync.Mutex
	spans        []SpanRecord
	transactions []SpanRecord
	errs         []error
}

type recordedSpan struct {
	tracer *RecordingTracer
	rec    SpanRecord
}

func (s *recordedSpan) End() {
	s.tracer.mu.Lock()
	defer s.tracer.mu.Unlock()

	s.tracer.spans = append(s.tracer.spans, s.rec)
	s.tracer.transactions = append(s.tracer.transactions, s.rec)
}

// Start records a new span and returns a Span whose End commits it to Payloads.
func (r *RecordingTracer) Start(
	ctx context.Context,
	storageType, adapter, operation string,
) (context.Context, tracing.Span) {
	return ctx, &recordedSpan{
		tracer: r,
		rec: SpanRecord{
			StorageType: storageType,
			Adapter:     adapter,
			Operation:   operation,
		},
	}
}

// RecordError records err in memory.
func (r *RecordingTracer) RecordError(_ context.Context, err error) {
	if err == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.errs = append(r.errs, err)
}

// LogFields implements tracing.Tracer.
func (*RecordingTracer) LogFields(context.Context) map[string]any {
	return nil
}

// Payloads returns a snapshot of all ended spans and transactions.
func (r *RecordingTracer) Payloads() Payloads {
	r.mu.Lock()
	defer r.mu.Unlock()

	spans := make([]SpanRecord, len(r.spans))
	copy(spans, r.spans)

	txs := make([]SpanRecord, len(r.transactions))
	copy(txs, r.transactions)

	return Payloads{
		Spans:        spans,
		Transactions: txs,
	}
}

// Errors returns a snapshot of recorded errors.
func (r *RecordingTracer) Errors() []error {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]error, len(r.errs))
	copy(out, r.errs)

	return out
}

// Install sets a fresh RecordingTracer as dal's active tracer for the duration
// of t and restores the previous tracer during cleanup.
func Install(t *testing.T) *RecordingTracer {
	t.Helper()

	rt := &RecordingTracer{}
	previous := tracing.Set(rt)

	t.Cleanup(func() {
		tracing.Set(previous)
	})

	return rt
}

// Record runs fn with a temporary RecordingTracer installed and returns fn's
// result along with the captured Payloads.
func Record(t *testing.T, fn func() (any, error)) (any, Payloads, error) {
	t.Helper()

	rt := &RecordingTracer{}
	previous := tracing.Set(rt)

	defer tracing.Set(previous)

	got, err := fn()

	return got, rt.Payloads(), err
}
