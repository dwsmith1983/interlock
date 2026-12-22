package store

import (
	"fmt"
	"strconv"
	"strings"
)

// BadRunRowError is a RUN# row that does not read: its key is not YYYY-MM-DD
// or YYYY-MM-DDThh, a time is not RFC3339, or an attribute has the wrong type.
// RunKey is the key as stored, Reason says which in text that holds no stored
// value, and Err is the unmarshal error of a wrong type, if any. Err is for the
// message only and deliberately not unwrapped.
type BadRunRowError struct {
	PipelineID, RunKey, Reason string
	Err                        error
}

// Error names the row by its key, cut and quoted (QuoteValue).
func (e *BadRunRowError) Error() string {
	msg := fmt.Sprintf("run row %s for %q: %s", QuoteValue(e.RunKey), e.PipelineID, e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// maxQuotedValueBytes bounds the input bytes QuoteValue takes from a stored
// value; strconv.Quote may still expand control or invalid bytes.
const maxQuotedValueBytes = 64

// QuoteValue quotes v, a value read from a table, cut to maxQuotedValueBytes
// and marked with ... when longer; ToValidUTF8 drops a rune the cut splits.
func QuoteValue(v string) string {
	if len(v) <= maxQuotedValueBytes {
		return strconv.Quote(v)
	}
	return strconv.Quote(strings.ToValidUTF8(v[:maxQuotedValueBytes], "")) + "..."
}
