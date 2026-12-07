//go:build !e2e

package alert

// slackPostMessageURL is where alerts are posted. Binaries built with -tags
// e2e post to the e2e mock instead (e2e_on.go).
func slackPostMessageURL() string { return "https://slack.com/api/chat.postMessage" }

// retryDelayCapSeconds is the longest doubling wait before an alert's next
// try. Binaries built with -tags e2e may lower it (e2e_on.go).
func retryDelayCapSeconds() int { return maxDelaySeconds }
