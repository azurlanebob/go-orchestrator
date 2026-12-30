package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/azurlanebob/go-orchestrator/internal/orchestrator"
	"github.com/azurlanebob/go-orchestrator/internal/queue"
	"github.com/azurlanebob/go-orchestrator/internal/reviewer"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var httpTracer = otel.Tracer("azurlanebob/go-orchestrator/http")

type Handler struct {
	orch          *orchestrator.Service
	webhookSecret string
	logger        *slog.Logger
}

func NewHandler(orch *orchestrator.Service, webhookSecret string, logger *slog.Logger) *Handler {
	return &Handler{
		orch:          orch,
		webhookSecret: webhookSecret,
		logger:        logger,
	}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("POST /webhooks/linear", h.handleLinearWebhook)
	mux.HandleFunc("GET /v1/dev-queue/status", h.handleDevQueueStatus)
	mux.HandleFunc("POST /v1/dev-queue/pop", h.handleDevQueuePop)
	return mux
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":    "ok",
		"service":   "go-orchestrator",
		"engine":    "go",
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	})
}

type linearWebhookPayload struct {
	Action string `json:"action"`
	Type   string `json:"type"`
	URL    string `json:"url"`
	Data   struct {
		ID          string `json:"id"`
		Identifier  string `json:"identifier"`
		TeamID      string `json:"teamId"`
		Title       string `json:"title"`
		Description string `json:"description"`
		BranchName  string `json:"branchName"`
		IssueID     string `json:"issueId"`
		ParentID    string `json:"parentId"`
		Body        string `json:"body"`
		Parent      struct {
			ID string `json:"id"`
		} `json:"parent"`
		Issue       struct {
			ID    string `json:"id"`
			State struct {
				ID   string `json:"id"`
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"state"`
		} `json:"issue"`
		State struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Type string `json:"type"`
		} `json:"state"`
	} `json:"data"`
	UpdatedFrom map[string]any `json:"updatedFrom"`
}

func (h *Handler) handleLinearWebhook(w http.ResponseWriter, r *http.Request) {
	_, span := httpTracer.Start(r.Context(), "POST /webhooks/linear", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	if sc := span.SpanContext(); sc.HasTraceID() {
		w.Header().Set("X-Trace-Id", sc.TraceID().String())
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}

	if h.webhookSecret != "" {
		sig := r.Header.Get("Linear-Signature")
		if !verifyLinearSignature(body, sig, h.webhookSecret) {
			span.SetAttributes(attribute.Bool("webhook.signature_valid", false))
			if h.logger != nil {
				h.logger.Warn("linear_webhook.invalid_signature")
			}
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid signature"})
			return
		}
		span.SetAttributes(attribute.Bool("webhook.signature_valid", true))
	}

	var payload linearWebhookPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}

	span.SetAttributes(
		attribute.String("linear.event_type", payload.Type),
		attribute.String("linear.action", payload.Action),
		attribute.String("linear.identifier", payload.Data.Identifier),
	)

	// Stage 1a: Issue created -> async AI PM review & comment (skip Backlog drafts and closed states)
	if payload.Type == "Issue" && payload.Action == "create" && payload.Data.ID != "" {
		if isIgnoredIssueCreateState(payload.Data.State.Name, payload.Data.State.Type) {
			span.SetAttributes(attribute.String("linear.skipped_state", payload.Data.State.Name))
			if h.logger != nil {
				h.logger.Info("linear_webhook.issue_create_skipped_state",
					"issue", payload.Data.Identifier,
					"state", payload.Data.State.Name,
					"state_type", payload.Data.State.Type,
				)
			}
		} else {
			ticket := reviewer.Ticket{
				ID:          payload.Data.ID,
				Identifier:  payload.Data.Identifier,
				TeamID:      payload.Data.TeamID,
				Title:       payload.Data.Title,
				Description: payload.Data.Description,
				URL:         payload.URL,
			}
			parentTrace := trace.ContextWithSpanContext(context.Background(), span.SpanContext())
			go func() {
				bgCtx, cancel := context.WithTimeout(parentTrace, 45*time.Second)
				defer cancel()
				if err := h.orch.ReviewCreatedIssue(bgCtx, ticket); err != nil && h.logger != nil {
					h.logger.Error("linear_webhook.async_review_failed", "issue", ticket.Identifier, "error", err.Error())
				}
			}()
		}
	}

	// Stage 1a': Issue transitioned to "Todo" (e.g. promoted from Backlog draft) -> async AI PM review & discussion
	if payload.Type == "Issue" && payload.Action == "update" && payload.Data.ID != "" && isTodoTransition(payload) {
		ticket := reviewer.Ticket{
			ID:          payload.Data.ID,
			Identifier:  payload.Data.Identifier,
			TeamID:      payload.Data.TeamID,
			Title:       payload.Data.Title,
			Description: payload.Data.Description,
			URL:         payload.URL,
		}
		parentTrace := trace.ContextWithSpanContext(context.Background(), span.SpanContext())
		go func() {
			bgCtx, cancel := context.WithTimeout(parentTrace, 45*time.Second)
			defer cancel()
			if err := h.orch.ReviewCreatedIssue(bgCtx, ticket); err != nil && h.logger != nil {
				h.logger.Error("linear_webhook.async_todo_review_failed", "issue", ticket.Identifier, "error", err.Error())
			}
		}()
	}

	// Stage 1b: User replied in Linear comments -> async multi-turn review/queue (ignoring bot comments and Backlog drafts)
	if payload.Type == "Comment" && payload.Action == "create" {
		issueID := payload.Data.IssueID
		if issueID == "" {
			issueID = payload.Data.Issue.ID
		}
		if isBacklogState(payload.Data.Issue.State.Name, payload.Data.Issue.State.Type) {
			if h.logger != nil {
				h.logger.Info("linear_webhook.comment_skipped_backlog", "issue_id", issueID)
			}
		} else if issueID != "" && !orchestrator.IsBotComment(payload.Data.Body) {
			commentID := payload.Data.ID
			parentCommentID := strings.TrimSpace(payload.Data.ParentID)
			if parentCommentID == "" {
				parentCommentID = strings.TrimSpace(payload.Data.Parent.ID)
			}
			commentBody := payload.Data.Body
			parentTrace := trace.ContextWithSpanContext(context.Background(), span.SpanContext())
			go func() {
				bgCtx, cancel := context.WithTimeout(parentTrace, 45*time.Second)
				defer cancel()
				if err := h.orch.HandleIssueComment(bgCtx, issueID, commentID, parentCommentID, commentBody); err != nil && h.logger != nil {
					h.logger.Error("linear_webhook.async_comment_failed", "issue_id", issueID, "error", err.Error())
				}
			}()
		}
	}

	// Stage 2: Issue transitioned to "In Progress" -> enqueue into Redis Sentinel for Antigravity Auto-Dev
	if payload.Type == "Issue" && payload.Action == "update" && payload.Data.ID != "" && isInProgressTransition(payload) {
		task := queue.DevTask{
			TaskType:       queue.TaskAutoDev,
			IssueID:        payload.Data.ID,
			Identifier:     payload.Data.Identifier,
			TeamID:         payload.Data.TeamID,
			Title:          payload.Data.Title,
			Description:    payload.Data.Description,
			IssueState:     payload.Data.State.Name,
			IssueStateType: payload.Data.State.Type,
			URL:            payload.URL,
			BranchName:     payload.Data.BranchName,
		}
		parentTrace := trace.ContextWithSpanContext(context.Background(), span.SpanContext())
		go func() {
			bgCtx, cancel := context.WithTimeout(parentTrace, 20*time.Second)
			defer cancel()
			if _, err := h.orch.EnqueueInProgressIssue(bgCtx, task); err != nil && h.logger != nil {
				h.logger.Error("linear_webhook.async_enqueue_failed", "issue", task.Identifier, "error", err.Error())
			}
		}()
	}

	// Stage 4: Issue transitioned to Done / Canceled / Duplicate -> enqueue zero-LLM archive signal for Antigravity sidebar cleanup
	if payload.Type == "Issue" && payload.Action == "update" && payload.Data.ID != "" && isClosedTransition(payload) {
		task := queue.DevTask{
			TaskType:       queue.TaskArchiveIssue,
			IssueID:        payload.Data.ID,
			Identifier:     payload.Data.Identifier,
			TeamID:         payload.Data.TeamID,
			Title:          payload.Data.Title,
			IssueState:     payload.Data.State.Name,
			IssueStateType: payload.Data.State.Type,
			URL:            payload.URL,
		}
		parentTrace := trace.ContextWithSpanContext(context.Background(), span.SpanContext())
		go func() {
			bgCtx, cancel := context.WithTimeout(parentTrace, 20*time.Second)
			defer cancel()
			if _, err := h.orch.EnqueueArchiveIssue(bgCtx, task); err != nil && h.logger != nil {
				h.logger.Error("linear_webhook.async_archive_enqueue_failed", "issue", task.Identifier, "error", err.Error())
			}
		}()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"accepted": true,
		"type":     payload.Type,
		"action":   payload.Action,
	})
}

func isBacklogState(stateName, stateType string) bool {
	return strings.EqualFold(strings.TrimSpace(stateType), "backlog") ||
		strings.EqualFold(strings.TrimSpace(stateName), "Backlog")
}

func isIgnoredIssueCreateState(stateName, stateType string) bool {
	if isBacklogState(stateName, stateType) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(stateType)) {
	case "completed", "canceled", "duplicate":
		return true
	default:
		return false
	}
}

func isTodoTransition(p linearWebhookPayload) bool {
	if p.UpdatedFrom == nil {
		return false
	}
	if _, changed := p.UpdatedFrom["stateId"]; !changed {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(p.Data.State.Name), "Todo") ||
		strings.EqualFold(strings.TrimSpace(p.Data.State.Type), "unstarted")
}

func isInProgressTransition(p linearWebhookPayload) bool {
	if p.UpdatedFrom == nil {
		return false
	}
	if _, changed := p.UpdatedFrom["stateId"]; !changed {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(p.Data.State.Name), "In Progress") ||
		strings.EqualFold(strings.TrimSpace(p.Data.State.Type), "started")
}

func isClosedTransition(p linearWebhookPayload) bool {
	if p.UpdatedFrom == nil {
		return false
	}
	if _, changed := p.UpdatedFrom["stateId"]; !changed {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(p.Data.State.Type)) {
	case "completed", "canceled", "duplicate":
		return true
	}
	switch strings.ToLower(strings.TrimSpace(p.Data.State.Name)) {
	case "done", "canceled", "cancelled", "duplicate":
		return true
	}
	return false
}

func (h *Handler) handleDevQueueStatus(w http.ResponseWriter, r *http.Request) {
	if !h.isInternalOrAuthorized(r) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
		return
	}
	n, err := h.orch.DevQueueLength(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queue_length": n})
}

func (h *Handler) handleDevQueuePop(w http.ResponseWriter, r *http.Request) {
	if !h.isInternalOrAuthorized(r) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
		return
	}
	task, err := h.orch.PopDevTask(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (h *Handler) isInternalOrAuthorized(r *http.Request) bool {
	if secret := r.Header.Get("X-Orchestrator-Secret"); secret != "" && h.webhookSecret != "" {
		if subtle.ConstantTimeCompare([]byte(secret), []byte(h.webhookSecret)) == 1 {
			return true
		}
	}
	if r.Header.Get("CF-Connecting-IP") != "" || r.Header.Get("X-Forwarded-For") != "" {
		return false
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

func verifyLinearSignature(body []byte, sigHex, secret string) bool {
	if sigHex == "" {
		return false
	}
	provided, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(provided, mac.Sum(nil))
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
