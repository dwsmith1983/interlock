//go:build e2e

package alert

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestE2ESlackPostMessageURL(t *testing.T) {
	t.Setenv("E2E_SLACK_URL", "http://mock:8080/slack/api")
	assert.Equal(t, "http://mock:8080/slack/api/chat.postMessage", slackPostMessageURL())

	t.Setenv("E2E_SLACK_URL", "")
	assert.PanicsWithValue(t, "alert: E2E_SLACK_URL is empty; an e2e build posts only to the e2e mock",
		func() { slackPostMessageURL() })
}

// E2E_ALERT_RETRY_MAX_SECONDS caps the doubling wait; Retry-After still sets
// the least wait, up to its own limit.
func TestE2ERetryDelayCap(t *testing.T) {
	t.Setenv("E2E_ALERT_RETRY_MAX_SECONDS", "2")
	for _, tt := range []struct {
		receiveCount, retryAfter int
		jitter                   float64
		want                     int32
	}{
		{1, 0, 0, 2},
		{10, 0, 0.99, 2},
		{1, 10, 0, 10},
		{1, 7200, 0, maxRetryAfterSeconds},
	} {
		assert.Equal(t, tt.want, retryDelaySeconds(tt.receiveCount, tt.retryAfter, tt.jitter), "%+v", tt)
	}

	for _, bad := range []string{"", "0", "-1", "two"} {
		t.Setenv("E2E_ALERT_RETRY_MAX_SECONDS", bad)
		assert.PanicsWithValue(t, "alert: E2E_ALERT_RETRY_MAX_SECONDS must be a whole number of seconds, at least 1",
			func() { retryDelaySeconds(1, 0, 0) }, "%q", bad)
	}
}
