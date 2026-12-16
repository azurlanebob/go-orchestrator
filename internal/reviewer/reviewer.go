package reviewer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type Ticket struct {
	ID                string
	Identifier        string
	TeamID            string
	Title             string
	Description       string
	URL               string
	DiscussionHistory string
}

type ReviewResult struct {
	Sufficient     bool     `json:"sufficient"`
	Summary        string   `json:"summary"`
	MissingDetails []string `json:"missing_details"`
	SuggestedPlan  []string `json:"suggested_plan"`
}

// TicketReviewer isolates LLM-powered technical specification review behind an interface.
type TicketReviewer interface {
	ReviewTicket(ctx context.Context, ticket Ticket) (ReviewResult, error)
}

type OpenAICompatibleReviewer struct {
	baseURL    string
	apiKey     string
	model      string
	httpClient *http.Client
}

func NewOpenAICompatibleReviewer(baseURL, apiKey, model string) *OpenAICompatibleReviewer {
	return &OpenAICompatibleReviewer{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		httpClient: &http.Client{
			Timeout: 35 * time.Second,
		},
	}
}

func (r *OpenAICompatibleReviewer) ReviewTicket(ctx context.Context, ticket Ticket) (ReviewResult, error) {
	systemPrompt := `你是資深雲原生微服務 Tech Lead（負責技術棧：Laravel Swoole、Go WebSocket、Vue 3、TiDB、Redis Sentinel、Cloudflare R2）。
請審查使用者在 Linear 建立或持續討論中的開發需求單是否已包含足夠的工程實作細節（例如：目標服務、API 路徑/參數、資料表/欄位關聯、驗收標準）。
若已有歷史討論留言，請針對使用者最新回覆做延伸回應：已被回答的問題不要重複追問；若細節已足以動工，請設 sufficient=true 並整理清楚的實作步驟。
請嚴格只回傳一個合法 JSON 物件，不要加 Markdown 程式碼區塊，格式如下：
{
  "sufficient": true 或 false,
  "summary": "1-3句繁體中文技術評估與回覆摘要",
  "missing_details": ["若仍有待確認細節，列出具體問題清單（繁體中文）"],
  "suggested_plan": ["若資訊已充足，列出 2-4 個簡明開發實作步驟（繁體中文）"]
}`

	userPrompt := fmt.Sprintf("Ticket: %s\n標題: %s\n原始描述:\n%s",
		ticket.Identifier, ticket.Title, fallbackDesc(ticket.Description))
	if strings.TrimSpace(ticket.DiscussionHistory) != "" {
		userPrompt += "\n\n歷史討論串（由舊到新）：\n" + ticket.DiscussionHistory
	}

	body, err := json.Marshal(map[string]any{
		"model":       r.model,
		"temperature": 0.2,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
	})
	if err != nil {
		return ReviewResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.baseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return ReviewResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return ReviewResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return ReviewResult{}, &ProviderHTTPError{
			StatusCode: resp.StatusCode,
			RetryAfter: parseRetryAfterHeader(resp.Header),
			Message:    "openai-compatible reviewer returned error",
		}
	}

	var completion struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&completion); err != nil {
		return ReviewResult{}, err
	}
	if len(completion.Choices) == 0 {
		return ReviewResult{}, fmt.Errorf("empty llm reviewer choices")
	}

	raw := extractJSONObject(completion.Choices[0].Message.Content)
	var result ReviewResult
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return ReviewResult{
			Sufficient: false,
			Summary:    "AI 審查輸出格式異常，請補充更明確的 API 與資料表規格。",
			MissingDetails: []string{
				"請明確列出目標微服務（laravel-api / go-chat / vue-web）",
				"請補充 API 請求參數、回傳欄位與 TiDB 資料表影響範圍",
			},
		}, nil
	}
	return result, nil
}

func extractJSONObject(s string) string {
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return strings.TrimSpace(s)
}

func fallbackDesc(s string) string {
	if strings.TrimSpace(s) == "" {
		return "（未填寫描述）"
	}
	return s
}

// HeuristicReviewer is a zero-dependency fallback when no LLM API key is configured.
type HeuristicReviewer struct{}

func (HeuristicReviewer) ReviewTicket(_ context.Context, ticket Ticket) (ReviewResult, error) {
	desc := strings.TrimSpace(ticket.Description)
	if len([]rune(desc)) < 30 {
		return ReviewResult{
			Sufficient: false,
			Summary:    "目前需求描述較簡略，尚不足以直接進入自動開發階段。",
			MissingDetails: []string{
				"請說明此需求屬於哪一個服務（laravel-api / go-chat / vue-web）",
				"請補充 API 參數、預期回傳格式與 TiDB/Redis 資料表變更需求",
				"請列出可測試的驗收條件（Acceptance Criteria）",
			},
		}, nil
	}
	return ReviewResult{
		Sufficient: true,
		Summary:    "需求包含足夠上下文，已可推進至開發排程。",
		SuggestedPlan: []string{
			"確認 specs/openapi.yaml 契約並新增測試案例",
			"建立 feature/* 分支完成容器內實作與單元測試",
			"發起 PR 觸發 GitHub Actions CI 與 ArgoCD UAT 自動同步",
		},
	}, nil
}
