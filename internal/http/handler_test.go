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
	"github.com/azurlanebob/go-orchestrator/internal/linear"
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
	issueDetails linear.IssueDetails
}

func (m *mockLinear) GetIssueWithComments(_ context.Context, _ string) (linear.IssueDetails, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.issueDetails, nil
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

func TestLinearWebhookHandlesUserReplyAndIgnoresBotComments(t *testing.T) {
	done := make(chan struct{})
	lin := &mockLinear{
		doneCh: done,
		issueDetails: linear.IssueDetails{
			ID:          "iss-5",
			Identifier:  "BOB-5",
			TeamID:      "team-1",
			Title:       "玩家身份卡",
			Description: "用身份卡取代強制職業選擇",
			StateName:   "Todo",
			StateType:   "unstarted",
			Comments: []linear.CommentItem{
				{ID: "c1", Body: "### 🤖 AI Orchestrator 需求澄清建議\n請補充資料庫結構", Author: "bot"},
				{ID: "c2", Body: "資料庫用 TiDB JSON 欄位存，API 放 laravel-api", Author: "陳耀峰"},
			},
		},
	}
	rev := slowReviewer{
		delay: 20 * time.Millisecond,
		result: reviewer.ReviewResult{
			Sufficient:    true,
			Summary:       "已收到補充規格，可以動工",
			SuggestedPlan: []string{"新增 player_cards JSON 欄位與 API"},
		},
	}
	orch := orchestrator.NewService(lin, rev, notifier.NoopNotifier{}, queue.NewMemoryQueue(), "Ready for Dev", "Todo", nil)
	h := httpapi.NewHandler(orch, "my-secret", nil)

	// 1. Bot's own comment MUST be ignored (no infinite loop)
	botPayload := []byte(`{"action":"create","type":"Comment","data":{"id":"c-bot","issueId":"iss-5","body":"### 🤖 AI Orchestrator 需求澄清建議\n\n<!-- ai-orchestrator-bot -->"}}`)
	botReq := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(botPayload))
	botReq.Header.Set("Linear-Signature", signBody(botPayload, "my-secret"))
	botRec := httptest.NewRecorder()
	h.Routes().ServeHTTP(botRec, botReq)
	if botRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on bot comment, got %d", botRec.Code)
	}
	time.Sleep(60 * time.Millisecond)
	lin.mu.Lock()
	if len(lin.comments) != 0 {
		lin.mu.Unlock()
		t.Fatalf("expected bot comment to be ignored, got %d replies", len(lin.comments))
	}
	lin.mu.Unlock()

	// 2. Human reply MUST trigger full-thread review & reply
	userPayload := []byte(`{"action":"create","type":"Comment","data":{"id":"c2","issueId":"iss-5","body":"資料庫用 TiDB JSON 欄位存，API 放 laravel-api"}}`)
	userReq := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(userPayload))
	userReq.Header.Set("Linear-Signature", signBody(userPayload, "my-secret"))
	userRec := httptest.NewRecorder()
	h.Routes().ServeHTTP(userRec, userReq)
	if userRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on user reply, got %d", userRec.Code)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async comment reply review")
	}

	lin.mu.Lock()
	defer lin.mu.Unlock()
	if len(lin.comments) != 1 || !bytes.Contains([]byte(lin.comments[0]), []byte(orchestrator.BotCommentMarker)) {
		t.Fatalf("expected 1 tagged AI reply comment, got %+v", lin.comments)
	}
}

func TestQueueModeDelegatesIssueAndCommentToAntigravityWithoutLLM(t *testing.T) {
	lin := &mockLinear{
		issueDetails: linear.IssueDetails{
			ID:          "iss-5",
			Identifier:  "BOB-5",
			TeamID:      "team-1",
			Title:       "玩家身份卡",
			Description: "自由技能與被動卡片",
			StateName:   "Todo",
			StateType:   "unstarted",
		},
	}
	memQ := queue.NewMemoryQueue()
	orch := orchestrator.NewService(lin, nil, notifier.NoopNotifier{}, memQ, "Ready for Dev", "Todo", nil)
	orch.SetPMReviewMode("queue")
	h := httpapi.NewHandler(orch, "my-secret", nil)

	// 1. Issue create -> enqueued as review_issue (zero LLM calls!)
	createPayload := []byte(`{"action":"create","type":"Issue","data":{"id":"iss-5","identifier":"BOB-5","teamId":"team-1","title":"玩家身份卡","description":"自由技能"}}`)
	req1 := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(createPayload))
	req1.Header.Set("Linear-Signature", signBody(createPayload, "my-secret"))
	rec1 := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec1.Code)
	}

	// 2. Human reply comment -> enqueued as reply_comment (zero LLM calls!)
	commentPayload := []byte(`{"action":"create","type":"Comment","data":{"id":"c-99","issueId":"iss-5","body":"我希望用 JSON 存身份卡"}}`)
	req2 := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(commentPayload))
	req2.Header.Set("Linear-Signature", signBody(commentPayload, "my-secret"))
	rec2 := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec2.Code)
	}

	// Wait for both tasks in queue
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n, _ := memQ.Length(context.Background())
		if n == 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	t1, _ := memQ.Pop(context.Background())
	t2, _ := memQ.Pop(context.Background())
	if t1 == nil || t2 == nil {
		t.Fatalf("expected 2 queued tasks for Antigravity, got %v, %v", t1, t2)
	}
	types := map[queue.TaskType]bool{t1.TaskType: true, t2.TaskType: true}
	if !types[queue.TaskReviewIssue] || !types[queue.TaskReplyComment] {
		t.Fatalf("expected review_issue & reply_comment, got %+v", types)
	}

	// 3. Human reply on an "In Progress" (started) issue MUST ALSO be queued (e.g. CI failure feedback)
	lin.mu.Lock()
	lin.issueDetails.StateName = "In Progress"
	lin.issueDetails.StateType = "started"
	lin.mu.Unlock()
	inProgComment := []byte(`{"action":"create","type":"Comment","data":{"id":"c-100","parentId":"c-root-42","issueId":"iss-5","body":"CI 失敗了，幫我檢查一下"}}`)
	req3 := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(inProgComment))
	req3.Header.Set("Linear-Signature", signBody(inProgComment, "my-secret"))
	rec3 := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec3.Code)
	}
	deadline2 := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline2) {
		n, _ := memQ.Length(context.Background())
		if n == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	t3, _ := memQ.Pop(context.Background())
	if t3 == nil || t3.TaskType != queue.TaskReplyComment || t3.CommentID != "c-100" || t3.ParentCommentID != "c-root-42" {
		t.Fatalf("expected In Progress human comment to be queued with parent_comment_id=c-root-42, got %+v", t3)
	}

	// Verify top-level comment falls back parent_comment_id to its own comment_id
	for _, tk := range []*queue.DevTask{t1, t2} {
		if tk.TaskType == queue.TaskReplyComment && tk.ParentCommentID != "c-99" {
			t.Fatalf("expected top-level comment parent_comment_id=c-99, got %+v", tk)
		}
	}
}

func TestLinearWebhookIgnoresBacklogDraftsAndReviewsOnTodoTransition(t *testing.T) {
	lin := &mockLinear{
		issueDetails: linear.IssueDetails{
			ID:          "iss-draft",
			Identifier:  "BOB-99",
			TeamID:      "team-1",
			Title:       "草案想法",
			Description: "先寫在 Backlog 備忘",
			StateName:   "Backlog",
			StateType:   "backlog",
		},
	}
	memQ := queue.NewMemoryQueue()
	orch := orchestrator.NewService(lin, nil, notifier.NoopNotifier{}, memQ, "Ready for Dev", "Todo", nil)
	orch.SetPMReviewMode("queue")
	h := httpapi.NewHandler(orch, "my-secret", nil)

	send := func(payload []byte) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(payload))
		req.Header.Set("Linear-Signature", signBody(payload, "my-secret"))
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	// 1. Issue created in Backlog MUST be ignored (zero queue enqueue, zero tokens)
	send([]byte(`{
		"action":"create",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-99/draft",
		"data":{
			"id":"iss-draft",
			"identifier":"BOB-99",
			"teamId":"team-1",
			"title":"草案想法",
			"description":"先寫在 Backlog 備忘",
			"state":{"id":"st-backlog","name":"Backlog","type":"backlog"}
		}
	}`))

	// 2. Editing description while still in Backlog MUST be ignored
	send([]byte(`{
		"action":"update",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-99/draft",
		"data":{
			"id":"iss-draft",
			"identifier":"BOB-99",
			"teamId":"team-1",
			"title":"草案想法 v2",
			"description":"補充草案細節",
			"state":{"id":"st-backlog","name":"Backlog","type":"backlog"}
		},
		"updatedFrom":{"description":"先寫在 Backlog 備忘"}
	}`))

	// 3. Comment on a Backlog issue MUST be ignored
	send([]byte(`{
		"action":"create",
		"type":"Comment",
		"data":{"id":"c-draft-1","issueId":"iss-draft","body":"自己補記一段想法"}
	}`))

	time.Sleep(100 * time.Millisecond)
	if n, _ := memQ.Length(context.Background()); n != 0 {
		t.Fatalf("expected Backlog create/edit/comment to enqueue 0 tasks, got %d", n)
	}

	// 4. Moving the issue from Backlog -> Todo MUST enqueue review_issue for discussion
	send([]byte(`{
		"action":"update",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-99/draft",
		"data":{
			"id":"iss-draft",
			"identifier":"BOB-99",
			"teamId":"team-1",
			"title":"草案想法 v2",
			"description":"補充草案細節",
			"state":{"id":"st-todo","name":"Todo","type":"unstarted"}
		},
		"updatedFrom":{"stateId":"st-backlog"}
	}`))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := memQ.Length(context.Background()); n == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	task, _ := memQ.Pop(context.Background())
	if task == nil || task.TaskType != queue.TaskReviewIssue || task.Identifier != "BOB-99" {
		t.Fatalf("expected review_issue task on Backlog->Todo transition, got %+v", task)
	}

	// 5. Editing title/description while already in Todo (no stateId change) MUST NOT re-enqueue review_issue
	send([]byte(`{
		"action":"update",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-99/draft",
		"data":{
			"id":"iss-draft",
			"identifier":"BOB-99",
			"teamId":"team-1",
			"title":"草案想法 v3",
			"description":"微調標題",
			"state":{"id":"st-todo","name":"Todo","type":"unstarted"}
		},
		"updatedFrom":{"title":"草案想法 v2"}
	}`))
	time.Sleep(80 * time.Millisecond)
	if n, _ := memQ.Length(context.Background()); n != 0 {
		t.Fatalf("expected non-state update in Todo to enqueue 0 tasks, got %d", n)
	}
}

func TestLinearWebhookEnqueuesArchiveIssueOnDoneAndCanceled(t *testing.T) {
	memQ := queue.NewMemoryQueue()
	lin := &mockLinear{}
	orch := orchestrator.NewService(lin, slowReviewer{}, notifier.NoopNotifier{}, memQ, "Ready for Dev", "Todo", nil)
	orch.SetPMReviewMode("queue")
	h := httpapi.NewHandler(orch, "my-secret", nil)

	send := func(body []byte) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/webhooks/linear", bytes.NewReader(body))
		req.Header.Set("Linear-Signature", signBody(body, "my-secret"))
		rec := httptest.NewRecorder()
		h.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
	}

	send([]byte(`{
		"action":"update",
		"type":"Issue",
		"url":"https://linear.app/bobchen/issue/BOB-53/admin",
		"data":{
			"id":"iss-53",
			"identifier":"BOB-53",
			"teamId":"team-1",
			"title":"Admin 後台",
			"state":{"id":"st-done","name":"Done","type":"completed"}
		},
		"updatedFrom":{"stateId":"st-review"}
	}`))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := memQ.Length(context.Background()); n == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	task, _ := memQ.Pop(context.Background())
	if task == nil || task.TaskType != queue.TaskArchiveIssue || task.Identifier != "BOB-53" || task.IssueState != "Done" {
		t.Fatalf("expected archive_issue task for BOB-53, got %+v", task)
	}

	// Non-state edit while already Done must NOT enqueue archive_issue
	send([]byte(`{
		"action":"update",
		"type":"Issue",
		"data":{
			"id":"iss-53",
			"identifier":"BOB-53",
			"teamId":"team-1",
			"title":"Admin 後台 v2",
			"state":{"id":"st-done","name":"Done","type":"completed"}
		},
		"updatedFrom":{"title":"Admin 後台"}
	}`))
	time.Sleep(80 * time.Millisecond)
	if n, _ := memQ.Length(context.Background()); n != 0 {
		t.Fatalf("expected non-state update in Done to enqueue 0 tasks, got %d", n)
	}
}
