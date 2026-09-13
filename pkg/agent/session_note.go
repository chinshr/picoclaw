package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/logger"
)

// sessionNoteMaxTextLen bounds a single mirrored line.
const sessionNoteMaxTextLen = 8192

// sessionNoteRequest is the wire payload for /hooks/session-note.
type sessionNoteRequest struct {
	Channel  string `json:"channel"`
	ChatID   string `json:"chat_id"`
	SenderID string `json:"sender_id,omitempty"`
	Text     string `json:"text"`
}

// sessionNotePrefix labels a mirrored line so the model knows a worker, not
// the steward and not itself, wrote it. Kept short and stable: AGENTS.md
// refers to it.
const sessionNotePrefix = "[chat post by "

func sessionNoteContent(senderID, text string) string {
	return sessionNotePrefix + senderID + " — already delivered to the steward, do not repeat it]\n" + text
}

// contextResyncer is an optional ContextManager capability: re-reconcile a
// session's stored context from the session JSONL, which is authoritative.
//
// Implemented by context managers that keep a SEPARATE copy of history
// (seahorse). A manager that reads the session store directly (legacy) needs
// no resync and simply does not implement this.
type contextResyncer interface {
	ResyncSession(ctx context.Context, sessionKey string)
}

// AppendSessionNote records text in the conversation history of the session
// that (channel, chat_id) routes to, as a labelled user-role context message,
// without running a turn.
//
// This exists because out-of-band workers (the library check-in worker) post
// lines to the chat over the platform API directly. The user reads them as
// "the bot said this", but the agent's session history never sees them — so a
// follow-up like "2." (answering a numbered list the worker posted) reaches a
// model with no idea any list exists, and it improvises. Mirroring every
// worker-posted line here makes the session history match the conversation
// the user is actually having.
func (al *AgentLoop) AppendSessionNote(channel, chatID, senderID, text string) (string, error) {
	channel = strings.TrimSpace(channel)
	chatID = strings.TrimSpace(chatID)
	text = strings.TrimSpace(text)
	if channel == "" || chatID == "" {
		return "", fmt.Errorf("session note requires channel and chat_id")
	}
	if text == "" {
		return "", fmt.Errorf("session note requires text")
	}
	if len(text) > sessionNoteMaxTextLen {
		text = text[:sessionNoteMaxTextLen]
	}
	if senderID == "" {
		senderID = "worker"
	}

	// Resolve exactly as an inbound message on this chat would, so the note
	// lands in the same session the agent will load on the next turn.
	msg := bus.InboundMessage{
		Channel:  channel,
		ChatID:   chatID,
		SenderID: senderID,
		Content:  text,
	}
	route, agentInst, err := al.resolveMessageRoute(msg)
	if err != nil {
		return "", err
	}
	if agentInst.Sessions == nil {
		return "", fmt.Errorf("agent %q has no session store", route.AgentID)
	}
	allocation := al.allocateRouteSession(route, msg)

	// Store the line as CONTEXT, never as the assistant's own words.
	//
	// Until 2026-09-13 every mirrored line was stored with role "assistant",
	// and a line arriving after the agent's reply was appended INTO that reply
	// ("keep alternation"). Nobody answers a visit note, so days of them piled
	// into one assistant turn: "Snapping a photo now…" followed by fourteen
	// "Little Library visit — …" lines, and "Got it — queued for check-in
	// (#N)…" followed by "an item was returned … confidence 84%". The model
	// then completed the pattern it had seen itself produce: after its next
	// receipt it wrote a visit note of its own (an invented "confidence 85%"),
	// and after "Snapping a photo now" it replayed the whole stack. Every merge
	// also EDITED a stored message, which seahorse's bootstrap treats as a
	// prefix mismatch and answers with a full clear-and-rebuild.
	//
	// A user-role message with a plain provenance label is the normal prompt
	// shape (a trailing user message is what every turn already starts from),
	// the model reads it as something that happened in the chat rather than
	// something it said, and consecutive user messages are fine for the
	// OpenAI-compatible providers this gateway talks to.
	agentInst.Sessions.AddMessage(allocation.SessionKey, "user", sessionNoteContent(senderID, text))
	if err := agentInst.Sessions.Save(allocation.SessionKey); err != nil {
		logger.WarnCF("agent", "session note: save failed", map[string]any{
			"session_key": allocation.SessionKey,
			"error":       err.Error(),
		})
	}
	// The active ContextManager keeps its OWN copy of history, and that copy -
	// not this JSONL store - is what the next turn builds its prompt from
	// (pipeline_setup.go calls ContextManager.Assemble). Writing only here is
	// why mirrored worker lines stayed invisible to the model until the next
	// gateway restart, when startup bootstrap finally reconciled them.
	//
	// Ingest cannot express the merge branch above: Ingest appends a message,
	// while the merge EDITS the trailing assistant message. Re-run the same
	// whole-session reconciliation the gateway performs at startup instead - it
	// diffs against stored state and ingests only what actually changed.
	if resync, ok := al.contextManager.(contextResyncer); ok {
		resync.ResyncSession(context.Background(), allocation.SessionKey)
	}

	logger.InfoCF("agent", "Session note appended", map[string]any{
		"channel":     channel,
		"chat_id":     chatID,
		"session_key": allocation.SessionKey,
		"text_len":    len(text),
	})
	return allocation.SessionKey, nil
}

// SessionNoteHandler serves POST /hooks/session-note.
//
// Auth is a single shared token — config.json “gateway.hooks_token“ or the
// PICOCLAW_HOOKS_TOKEN env override (env.Parse applies it at config load like
// every other secret) — sent as "Authorization: Bearer <token>" or
// "X-Hooks-Token: <token>". With no token configured the endpoint refuses
// every request rather than being open. Read per-request from GetConfig so a
// hot reload picks up token changes.
func (al *AgentLoop) SessionNoteHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		token := ""
		if cfg := al.GetConfig(); cfg != nil {
			token = strings.TrimSpace(cfg.Gateway.HooksToken.String())
		}
		if token == "" {
			http.Error(
				w,
				"session-note hook disabled (set gateway.hooks_token or PICOCLAW_HOOKS_TOKEN)",
				http.StatusForbidden,
			)
			return
		}
		got := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if got == "" {
			got = strings.TrimSpace(r.Header.Get("X-Hooks-Token"))
		}
		if got != token {
			logger.WarnCF("agent", "session-note rejected: bad token", map[string]any{
				"remote": r.RemoteAddr,
			})
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		var req sessionNoteRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req); err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}
		sessionKey, err := al.AppendSessionNote(req.Channel, req.ChatID, req.SenderID, req.Text)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"session_key": sessionKey,
		})
	})
}
