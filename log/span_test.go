package log_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/log"
)

// recorded returns a context whose logger writes JSON records at debug level to out.
func recorded(t *testing.T, out *bytes.Buffer) context.Context {
	t.Helper()

	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	return log.NewContext(t.Context(), logger)
}

// records parses the JSON lines out holds.
func records(t *testing.T, out *bytes.Buffer) []map[string]any {
	t.Helper()

	var recs []map[string]any

	for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}

		var rec map[string]any

		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		recs = append(recs, rec)
	}

	return recs
}

func TestSpan(t *testing.T) {
	t.Run("logs the start at debug and the end at info with the duration", func(t *testing.T) {
		var out bytes.Buffer

		_, end := log.Span(recorded(t, &out), "import")
		end(nil)

		recs := records(t, &out)
		require.Len(t, recs, 2)

		assert.Equal(t, "DEBUG", recs[0]["level"])
		assert.Equal(t, "span start", recs[0]["msg"])
		assert.Equal(t, "import", recs[0]["span"])

		assert.Equal(t, "INFO", recs[1]["level"])
		assert.Equal(t, "span", recs[1]["msg"])
		assert.Equal(t, "import", recs[1]["span"])
		assert.Contains(t, recs[1], "duration")
		assert.NotContains(t, recs[1], "error")
		assert.NotContains(t, recs[1], "parent_span_id")

		id, ok := recs[1]["span_id"].(string)
		require.True(t, ok)
		assert.Regexp(t, `^[0-9a-f]{16}$`, id)
		assert.Equal(t, id, recs[0]["span_id"])
	})

	t.Run("logs the end at warn with the error", func(t *testing.T) {
		var out bytes.Buffer

		_, end := log.Span(recorded(t, &out), "import")
		end(errors.New("disk full"))

		recs := records(t, &out)
		require.Len(t, recs, 2)

		assert.Equal(t, "WARN", recs[1]["level"])
		assert.Equal(t, "span", recs[1]["msg"])
		assert.Equal(t, "disk full", recs[1]["error"])
		assert.Contains(t, recs[1], "duration")
	})

	t.Run("ties what is logged inside it to the span", func(t *testing.T) {
		var out bytes.Buffer

		spanCtx, end := log.Span(recorded(t, &out), "import")
		log.Ctx(spanCtx).Info("row imported")
		end(nil)

		recs := records(t, &out)
		require.Len(t, recs, 3)

		assert.Equal(t, "row imported", recs[1]["msg"])
		assert.Equal(t, "import", recs[1]["span"])
		assert.Equal(t, recs[2]["span_id"], recs[1]["span_id"])
	})

	t.Run("names the enclosing span as the parent of a nested one", func(t *testing.T) {
		var out bytes.Buffer

		outerCtx, endOuter := log.Span(recorded(t, &out), "outer")
		innerCtx, endInner := log.Span(outerCtx, "inner")
		log.Ctx(innerCtx).Info("inside")
		endInner(nil)
		endOuter(nil)

		recs := records(t, &out)
		require.Len(t, recs, 5) // outer start, inner start, inside, inner end, outer end

		byMsg := func(msg, span string) map[string]any {
			t.Helper()

			for _, rec := range recs {
				if rec["msg"] == msg && rec["span"] == span {
					return rec
				}
			}

			require.FailNow(t, "record not found", "%s/%s", msg, span)

			return nil
		}

		outer := byMsg("span", "outer")
		inner := byMsg("span", "inner")

		assert.NotContains(t, outer, "parent_span_id")
		assert.Equal(t, outer["span_id"], inner["parent_span_id"])
		assert.NotEqual(t, outer["span_id"], inner["span_id"])

		inside := byMsg("inside", "inner")
		assert.Equal(t, inner["span_id"], inside["span_id"])
	})

	t.Run("does not repeat the parent's span fields on a nested record", func(t *testing.T) {
		var out bytes.Buffer

		outerCtx, endOuter := log.Span(recorded(t, &out), "outer")
		_, endInner := log.Span(outerCtx, "inner")
		endInner(nil)
		endOuter(nil)

		for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
			assert.LessOrEqual(t, strings.Count(line, `"span_id"`), 1, line)
			assert.LessOrEqual(t, strings.Count(line, `"span":`), 1, line)
		}
	})

	t.Run("keeps the fields of the logger it started from", func(t *testing.T) {
		var out bytes.Buffer

		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})).With("request_id", "r-1")

		_, end := log.Span(log.NewContext(t.Context(), logger), "import")
		end(nil)

		for _, rec := range records(t, &out) {
			assert.Equal(t, "r-1", rec["request_id"])
		}
	})

	t.Run("carries its attrs on every record", func(t *testing.T) {
		var out bytes.Buffer

		spanCtx, end := log.Span(recorded(t, &out), "import", "file", "a.csv", slog.Int("rows", 3))
		log.Ctx(spanCtx).Info("row imported")
		end(nil)

		recs := records(t, &out)
		require.Len(t, recs, 3)

		for _, rec := range recs {
			assert.Equal(t, "a.csv", rec["file"])
			assert.InDelta(t, 3, rec["rows"], 0)
		}
	})

	t.Run("gives sibling spans different ids", func(t *testing.T) {
		var out bytes.Buffer

		ctx := recorded(t, &out)
		_, endA := log.Span(ctx, "a")
		_, endB := log.Span(ctx, "b")
		endA(nil)
		endB(nil)

		ids := map[any]bool{}

		for _, rec := range records(t, &out) {
			ids[rec["span_id"]] = true
		}

		assert.Len(t, ids, 2)
	})
}
