//go:build e2e

package alert

import (
	"os"
	"strconv"
)

// slackPostMessageURL is the e2e mock's chat.postMessage under E2E_SLACK_URL.
// It panics when E2E_SLACK_URL is empty: an e2e build must never post to Slack.
// So the alert unit tests fail under -tags e2e, and e2e-check runs only TestE2E.
func slackPostMessageURL() string {
	base := os.Getenv("E2E_SLACK_URL")
	if base == "" {
		panic("alert: E2E_SLACK_URL is empty; an e2e build posts only to the e2e mock")
	}
	return base + "/chat.postMessage"
}

// retryDelayCapSeconds is E2E_ALERT_RETRY_MAX_SECONDS, at most
// maxDelaySeconds, so that an e2e run goes through an alert's tries in seconds
// of the real time SQS visibility timeouts run on. Slack's Retry-After still
// sets the least wait. It panics on a missing or invalid value, which only a
// broken e2e deploy gives.
func retryDelayCapSeconds() int {
	seconds, err := strconv.Atoi(os.Getenv("E2E_ALERT_RETRY_MAX_SECONDS"))
	if err != nil || seconds < 1 {
		panic("alert: E2E_ALERT_RETRY_MAX_SECONDS must be a whole number of seconds, at least 1")
	}
	return min(seconds, maxDelaySeconds)
}
