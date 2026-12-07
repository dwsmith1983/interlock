//go:build !e2e

package alert

// slackPostMessageURL is where alerts are posted. Binaries built with -tags
// e2e post to the e2e mock instead (e2e_on.go).
func slackPostMessageURL() string { return "https://slack.com/api/chat.postMessage" }
