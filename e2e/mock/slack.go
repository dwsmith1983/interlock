package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// slackCall is one chat.postMessage request and the ts it was posted as.
type slackCall struct {
	Channel        string `json:"channel"`
	Text           string `json:"text"` // the section texts, joined
	ThreadTS       string `json:"threadTs"`
	ReplyBroadcast bool   `json:"replyBroadcast"`
	Token          string `json:"token"` // the bearer token: the e2e deploy's dummy
	TS             string `json:"ts"`
}

type slackState struct {
	calls []slackCall
}

func (s *server) slackPostMessage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
		Blocks  []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
		ThreadTS       string `json:"thread_ts"`
		ReplyBroadcast bool   `json:"reply_broadcast"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeText(w, http.StatusBadRequest, fmt.Sprintf("bad JSON: %v", err))
		return
	}
	call := slackCall{Channel: req.Channel, ThreadTS: req.ThreadTS, ReplyBroadcast: req.ReplyBroadcast,
		Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")}
	for _, b := range req.Blocks {
		call.Text += b.Text.Text
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	call.TS = fmt.Sprintf("1700000000.%06d", len(s.slack.calls)+1)
	s.slack.calls = append(s.slack.calls, call)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "channel": call.Channel, "ts": call.TS})
}

func (s *server) getSlackCalls(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	calls := append([]slackCall{}, s.slack.calls...)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, calls)
}
