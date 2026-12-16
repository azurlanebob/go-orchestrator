package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/azurlanebob/go-orchestrator/internal/orchestrator"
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
	} `json:"data"`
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

	// Strictly return HTTP 200 within <1s and dispatch AI review asynchronously via Goroutine
	if payload.Type == "Issue" && payload.Action == "create" && payload.Data.ID != "" {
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

	writeJSON(w, http.StatusOK, map[string]any{
		"accepted": true,
		"type":     payload.Type,
		"action":   payload.Action,
	})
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
