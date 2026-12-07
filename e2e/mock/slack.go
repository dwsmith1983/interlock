package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// slackCall is one chat.postMessage request and the answer it got.
type slackCall struct {
	Channel        string    `json:"channel"`
	Text           string    `json:"text"` // the section texts, joined
	ThreadTS       string    `json:"threadTs"`
	ReplyBroadcast bool      `json:"replyBroadcast"`
	Token          string    `json:"token"` // the bearer token: the e2e deploy's dummy
	Status         int       `json:"status"`
	Error          string    `json:"error"` // the ok:false error, or ""
	TS             string    `json:"ts"`    // the posted message's ts; "" when refused
	At             time.Time `json:"at"`    // real time, which SQS visibility timeouts run on
}

// slackReply is a scripted refusal: an HTTP status (200 when 0), an ok:false
// error (none for a bare HTTP error) and a Retry-After in seconds (when > 0).
type slackReply struct {
	Status     int    `json:"status"`
	Error      string `json:"error"`
	RetryAfter int    `json:"retryAfter"`
}

// slackScript refuses the next posts whose text contains match, one reply each.
type slackScript struct {
	Match   string       `json:"match"`
	Replies []slackReply `json:"replies"`
}

type slackState struct {
	calls   []slackCall
	scripts []*slackScript
	posted  int // accepted posts, which number the ts
}

func (s *server) setSlackScript(w http.ResponseWriter, r *http.Request) {
	var sc slackScript
	if err := decodeStrict(r.Body, &sc); err != nil {
		writeText(w, http.StatusBadRequest, err.Error())
		return
	}
	if sc.Match == "" || len(sc.Replies) == 0 {
		writeText(w, http.StatusBadRequest, `"match" and "replies" are required`)
		return
	}
	for _, reply := range sc.Replies {
		accepts := (reply.Status == 0 || reply.Status == http.StatusOK) && reply.Error == ""
		if accepts || reply.Status != 0 && (reply.Status < 200 || reply.Status > 599) || reply.RetryAfter < 0 {
			writeText(w, http.StatusBadRequest, fmt.Sprintf("reply %+v refuses nothing, has a status outside 200-599 or a negative retryAfter", reply))
			return
		}
	}
	s.mu.Lock()
	s.slack.scripts = append(s.slack.scripts, &sc)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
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
		Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), Status: http.StatusOK}
	for _, b := range req.Blocks {
		call.Text += b.Text.Text
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	call.At = s.now()
	reply, refused := s.nextSlackReply(call.Text)
	if !refused {
		s.slack.posted++
		call.TS = fmt.Sprintf("1700000000.%06d", s.slack.posted)
		s.slack.calls = append(s.slack.calls, call)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "channel": call.Channel, "ts": call.TS})
		return
	}
	call.Status, call.Error = max(reply.Status, http.StatusOK), reply.Error
	s.slack.calls = append(s.slack.calls, call)
	if reply.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(reply.RetryAfter))
	}
	if reply.Error == "" {
		writeText(w, call.Status, http.StatusText(call.Status))
		return
	}
	writeJSON(w, call.Status, map[string]any{"ok": false, "error": reply.Error})
}

// nextSlackReply takes the next scripted reply for text, if any. It must be
// called with s.mu held.
func (s *server) nextSlackReply(text string) (slackReply, bool) {
	for _, sc := range s.slack.scripts {
		if len(sc.Replies) > 0 && strings.Contains(text, sc.Match) {
			reply := sc.Replies[0]
			sc.Replies = sc.Replies[1:]
			return reply, true
		}
	}
	return slackReply{}, false
}

func (s *server) getSlackCalls(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	calls := append([]slackCall{}, s.slack.calls...)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, calls)
}
