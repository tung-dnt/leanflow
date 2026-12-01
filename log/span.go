package log

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"
)

// spanKey is the key of the current span in a context.
type spanKey struct{}

// spanState is what a context keeps of its current span: the id, so a nested span can name its parent, and the
// loggers, so a nested span builds on the logger the span was started from and not on one that already carries
// the parent's span fields, which would log those fields twice.
type spanState struct {
	id     string
	base   *slog.Logger // the logger the span was started from
	logger *slog.Logger // base plus the span's fields
}

// Span starts the operation name. The returned context carries a logger (Ctx) with span=name, span_id=<new id> and,
// when ctx was already inside a span, parent_span_id=<that span's id>, plus attrs; everything logged with it is
// tied to the span. end logs one record when the operation ends: message "span", duration, and error when err is
// non-nil. end is to be called once, when the operation is over; a second call logs a second end record.
func Span(ctx context.Context, name string, attrs ...any) (context.Context, func(err error)) {
	base := Ctx(ctx)
	id := newSpanID()
	fields := []any{"span", name, "span_id", id}

	if parent, ok := ctx.Value(spanKey{}).(spanState); ok {
		// The context's logger is the parent span's unless the caller installed another since.
		if base == parent.logger {
			base = parent.base
		}

		fields = append(fields, "parent_span_id", parent.id)
	}
	state := spanState{id: id, base: base, logger: base.With(append(fields, attrs...)...)}
	spanCtx := context.WithValue(NewContext(ctx, state.logger), spanKey{}, state)

	start := time.Now()
	state.logger.Debug("span start")

	return spanCtx, func(err error) {
		duration := time.Since(start)
		if err != nil {
			state.logger.Warn("span", "duration", duration, "error", err)

			return
		}

		state.logger.Info("span", "duration", duration)
	}
}

// newSpanID returns 16 random hex characters.
func newSpanID() string {
	var b [8]byte

	// crypto/rand.Read does not return an error: the runtime crashes the program when the system has no randomness.
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("read random span id: %v", err))
	}

	return hex.EncodeToString(b[:])
}
