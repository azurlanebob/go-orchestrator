package reviewer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

var reviewerRouterTracer = otel.Tracer("azurlanebob/go-orchestrator/llm-router")

// ProviderHTTPError preserves HTTP status & Retry-After hints for fallback routing.
type ProviderHTTPError struct {
	StatusCode int
	RetryAfter time.Duration
	Message    string
}

func (e *ProviderHTTPError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("llm reviewer status %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("llm reviewer returned status %d", e.StatusCode)
}

func parseRetryAfterHeader(h http.Header) time.Duration {
	if raw := strings.TrimSpace(h.Get("Retry-After")); raw != "" {
		if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	if raw := strings.TrimSpace(h.Get("x-ratelimit-reset-requests")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return 0
}

type NamedReviewer struct {
	Name     string
	Model    string
	Reviewer TicketReviewer
}

// FallbackReviewer routes ticket review calls across multiple LLM providers with
// automatic cooldown/circuit-breaking on HTTP 429/402/5xx failures.
type FallbackReviewer struct {
	providers       []NamedReviewer
	defaultCooldown time.Duration
	logger          *slog.Logger

	mu            sync.Mutex
	cooldownUntil map[string]time.Time
	nowFunc       func() time.Time
}

func NewFallbackReviewer(providers []NamedReviewer, defaultCooldown time.Duration, logger *slog.Logger) *FallbackReviewer {
	if defaultCooldown <= 0 {
		defaultCooldown = 5 * time.Minute
	}
	return &FallbackReviewer{
		providers:       providers,
		defaultCooldown: defaultCooldown,
		logger:          logger,
		cooldownUntil:   make(map[string]time.Time, len(providers)),
		nowFunc:         time.Now,
	}
}

func (f *FallbackReviewer) ReviewTicket(ctx context.Context, ticket Ticket) (ReviewResult, error) {
	if len(f.providers) == 0 {
		return HeuristicReviewer{}.ReviewTicket(ctx, ticket)
	}

	ctx, span := reviewerRouterTracer.Start(ctx, "LLM.FallbackReviewTicket")
	defer span.End()

	candidates := f.orderedCandidates()
	var lastErr error

	for idx, p := range candidates {
		res, err := p.Reviewer.ReviewTicket(ctx, ticket)
		if err == nil {
			span.SetAttributes(
				attribute.String("llm.provider", p.Name),
				attribute.String("llm.model", p.Model),
				attribute.Bool("llm.fallback_used", idx > 0 || p.Name != f.providers[0].Name),
			)
			return res, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return ReviewResult{}, err
		}

		cooldown := f.computeCooldown(err)
		f.markCooldown(p.Name, cooldown)
		if f.logger != nil {
			f.logger.Warn("reviewer.provider_fallback",
				"failed_provider", p.Name,
				"model", p.Model,
				"cooldown_sec", int(cooldown.Seconds()),
				"error", err.Error(),
			)
		}
		span.AddEvent("llm.provider_failed")
	}

	if lastErr != nil {
		span.RecordError(lastErr)
		span.SetStatus(codes.Error, lastErr.Error())
	}
	return ReviewResult{}, fmt.Errorf("all %d llm reviewers failed (last error: %w)", len(candidates), lastErr)
}

func (f *FallbackReviewer) orderedCandidates() []NamedReviewer {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := f.nowFunc()
	healthy := make([]NamedReviewer, 0, len(f.providers))
	cooling := make([]NamedReviewer, 0, len(f.providers))

	for _, p := range f.providers {
		until, ok := f.cooldownUntil[p.Name]
		if !ok || !now.Before(until) {
			delete(f.cooldownUntil, p.Name)
			healthy = append(healthy, p)
		} else {
			cooling = append(cooling, p)
		}
	}
	return append(healthy, cooling...)
}

func (f *FallbackReviewer) markCooldown(name string, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cooldownUntil[name] = f.nowFunc().Add(d)
}

func (f *FallbackReviewer) computeCooldown(err error) time.Duration {
	var httpErr *ProviderHTTPError
	if errors.As(err, &httpErr) {
		switch {
		case httpErr.StatusCode == http.StatusTooManyRequests:
			if httpErr.RetryAfter > 0 {
				if httpErr.RetryAfter < 30*time.Second {
					return 30 * time.Second
				}
				if httpErr.RetryAfter > 30*time.Minute {
					return 30 * time.Minute
				}
				return httpErr.RetryAfter
			}
			return f.defaultCooldown
		case httpErr.StatusCode == http.StatusPaymentRequired:
			return 15 * time.Minute
		case httpErr.StatusCode >= 500:
			return 2 * time.Minute
		}
	}
	return 2 * time.Minute
}
