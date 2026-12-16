package httpapi_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	httpapi "github.com/azurlanebob/go-orchestrator/internal/http"
	"github.com/azurlanebob/go-orchestrator/internal/notifier"
	"github.com/azurlanebob/go-orchestrator/internal/orchestrator"
	"github.com/azurlanebob/go-orchestrator/internal/queue"
	"github.com/azurlanebob/go-orchestrator/internal/reviewer"
)

type mockLinear struct {
	mu           sync.Mutex
	comments     []string
	updatedState string
	doneCh       chan struct{}
}

func (m *mockLinear) AddComment(_ context.Context, _, body string) error {
	m.mu.Lock()
	m.comments = append(m.comments, body)
	m.mu.Unlock()
	if m.doneCh != nil {
		select {
		case <-m.doneCh:
		default:
		}
	}
	return nil
}

func (m *mockLinear) FindStateID(_ context.Context, _ string, _ ...string) (string, string, error) {
	return "state-todo-1", "Todo", nil
}

func (m *mockLinear) UpdateIssueState(_ context.Context, _, stateID string) error {
	m.mu.Lock()
	m.updatedState = stateID
	m.mu.Unlock()
	if m.doneCh != nil {
		close(m.doneCh)
	}
	return nil
}

type slowReviewer struct {
	delay  time.Duration
	result reviewer.ReviewResult
}

func (s slowReviewer) ReviewTicket(_ context.Context, _ reviewer.Ticket) (reviewer.ReviewResult, error) {
	time.Sleep(s.delay)
	return s.result, nil
}

func signBody(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestLinearWebhookRejectsBadSignature(t *testing.T) {
	orch := orchestrator.NewService(&mockLinear{}, reviewer.HeuristicReviewer{}, notifier.NoopNotifier{}, queue.NewMemoryQueue(), "Ready for Dev", "Todo", nil)
	h := httpapi.NewHandler(orch, "super-secret", nil)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewBufferString(`{"action":"create","type":"Issue"}`))
	req.Header.Set("Linear-Signature", "deadbeef")
	rec := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid HMAC, got %d", rec.Code)
	}
}

func TestLinearWebhookReturnsFast200AndProcessesAsync(t *testing.T) {
	done := make(chan struct{})
	lin := &mockLinear{doneCh: done}
	rev := slowReviewer{
		delay: 150 * time.Millisecond,
		result: reviewer.ReviewResult{
			Sufficient:    true,
			Summary:       "規格完整",
			SuggestedPlan: []string{"新增 API 與測試"},
		},
	}
	orch := orchestrator.NewService(lin, rev, notifier.NoopNotifier{}, queue.NewMemoryQueue(), "Ready for Dev", "Todo", nil)
	h := httpapi.NewHandler(orch, "my-secret", nil)

	payload := []byte(`{"action":"create","type":"Issue","data":{"id":"iss-1","identifier":"BOB-1","teamId":"team-1","title":"新增 NPC 背包","description":"需要 TiDB inventory 表與 Laravel API"}}`)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(payload))
	req.Header.Set("Linear-Signature", signBody(payload, "my-secret"))

	start := time.Now()
	rec := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if elapsed >= 100*time.Millisecond {
		t.Fatalf("webhook handler blocked instead of async goroutine! elapsed=%v", elapsed)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async review goroutine")
	}

	lin.mu.Lock()
	defer lin.mu.Unlock()
	if len(lin.comments) != 1 || lin.updatedState != "state-todo-1" {
		t.Fatalf("expected 1 comment and state promotion, got comments=%d state=%q", len(lin.comments), lin.updatedState)
	}
}

func TestLinearWebhookEnqueuesInProgressTransitionAndDeduplicates(t *testing.T) {
	lin := &mockLinear{}
	memQ := queue.NewMemoryQueue()
	orch := orchestrator.NewService(lin, reviewer.HeuristicReviewer{}, notifier.NoopNotifier{}, memQ, "Ready for Dev", "Todo", nil)
	h := httpapi.NewHandler(orch, "my-secret", nil)

	payload := []byte(`{
		"action":"update",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-9/test",
		"data":{
			"id":"iss-9",
			"identifier":"BOB-9",
			"teamId":"team-1",
			"title":"NPC 頭像上傳",
			"description":"接上 R2 預簽名上傳",
			"branchName":"feature/bob-9-r2-avatar",
			"state":{"id":"st-2","name":"In Progress","type":"started"}
		},
		"updatedFrom":{"stateId":"st-1"}
	}`)

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(payload))
		req.Header.Set("Linear-Signature", signBody(payload, "my-secret"))
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 on update #%d, got %d", i+1, rec.Code)
		}
	}

	// Wait briefly for async goroutines
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n, _ := memQ.Length(context.Background())
		if n == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// External (Cloudflare) pop without secret must be rejected with 403
	extReq := httptest.NewRequest(http.MethodPost, "/v1/dev-queue/pop", nil)
	extReq.RemoteAddr = "10.0.0.5:43210"
	extReq.Header.Set("CF-Connecting-IP", "1.2.3.4")
	extRec := httptest.NewRecorder()
	h.Routes().ServeHTTP(extRec, extReq)
	if extRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for external pop request, got %d", extRec.Code)
	}

	// Loopback pop succeeds and returns exactly 1 deduplicated task
	popReq := httptest.NewRequest(http.MethodPost, "/v1/dev-queue/pop", nil)
	popReq.RemoteAddr = "127.0.0.1:54321"
	popRec := httptest.NewRecorder()
	h.Routes().ServeHTTP(popRec, popReq)
	if popRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for loopback pop, got %d", popRec.Code)
	}

	var popped struct {
		Task *queue.DevTask `json:"task"`
	}
	if err := json.Unmarshal(popRec.Body.Bytes(), &popped); err != nil {
		t.Fatalf("decode pop response: %v", err)
	}
	if popped.Task == nil || popped.Task.Identifier != "BOB-9" {
		t.Fatalf("unexpected popped task: %+v", popped.Task)
	}

	// Second pop must be empty (dedup prevented duplicate enqueue)
	popReq2 := httptest.NewRequest(http.MethodPost, "/v1/dev-queue/pop", nil)
	popReq2.RemoteAddr = "127.0.0.1:54322"
	popRec2 := httptest.NewRecorder()
	h.Routes().ServeHTTP(popRec2, popReq2)
	var popped2 struct {
		Task *queue.DevTask `json:"task"`
	}
	_ = json.Unmarshal(popRec2.Body.Bytes(), &popped2)
	if popped2.Task != nil {
		t.Fatalf("expected empty queue after deduplicated pop, got %+v", popped2.Task)
	}
}
