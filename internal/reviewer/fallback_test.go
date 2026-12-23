package reviewer_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/azurlanebob/go-orchestrator/internal/reviewer"
)

func TestFallbackReviewerFailsOverOn429AndRespectsCooldown(t *testing.T) {
	primaryHits := 0
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits++
		w.Header().Set("Retry-After", "180")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"quota exceeded"}`))
	}))
	defer primarySrv.Close()

	secondaryHits := 0
	secondarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondaryHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"{\"sufficient\":true,\"summary\":\"規格完整\",\"missing_details\":[],\"suggested_plan\":[\"實作 API\"]}"}}]}`))
	}))
	defer secondarySrv.Close()

	router := reviewer.NewFallbackReviewer([]reviewer.NamedReviewer{
		{Name: "groq", Model: "qwen/qwen3.8-27b", Reviewer: reviewer.NewOpenAICompatibleReviewer(primarySrv.URL, "k1", "qwen/qwen3.8-27b")},
		{Name: "openrouter", Model: "google/gemma-4-31b-it:free", Reviewer: reviewer.NewOpenAICompatibleReviewer(secondarySrv.URL, "k2", "google/gemma-4-31b-it:free")},
	}, 0, nil)

	ticket := reviewer.Ticket{ID: "id-1", Identifier: "BOB-1", Title: "NPC 背包系統", Description: "完整規格"}

	res1, err := router.ReviewTicket(context.Background(), ticket)
	if err != nil {
		t.Fatalf("first review failed: %v", err)
	}
	if !res1.Sufficient || res1.Summary != "規格完整" {
		t.Fatalf("unexpected review result: %+v", res1)
	}
	if primaryHits != 1 || secondaryHits != 1 {
		t.Fatalf("expected primary=1 secondary=1, got %d/%d", primaryHits, secondaryHits)
	}

	// Second call during cooldown skips primary completely
	res2, err := router.ReviewTicket(context.Background(), ticket)
	if err != nil {
		t.Fatalf("second review failed: %v", err)
	}
	if !res2.Sufficient {
		t.Fatalf("expected sufficient=true on second review")
	}
	if primaryHits != 1 || secondaryHits != 2 {
		t.Fatalf("expected primary skipped (1/2), got %d/%d", primaryHits, secondaryHits)
	}
}
