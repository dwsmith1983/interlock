//go:build e2e

package alert

import "os"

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
