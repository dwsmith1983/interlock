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
