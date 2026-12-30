package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/azurlanebob/go-orchestrator/internal/linear"
	"github.com/azurlanebob/go-orchestrator/internal/notifier"
	"github.com/azurlanebob/go-orchestrator/internal/queue"
	"github.com/azurlanebob/go-orchestrator/internal/reviewer"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var orchTracer = otel.Tracer("azurlanebob/go-orchestrator")

type Service struct {
	linear             linear.Client
	reviewer           reviewer.TicketReviewer
	notifier           notifier.Notifier
	devQueue           queue.DevQueue
	pmReviewMode       string
	readyState         string
	fallbackReadyState string
	logger             *slog.Logger
}

func NewService(
	linearClient linear.Client,
	ticketReviewer reviewer.TicketReviewer,
	notifySink notifier.Notifier,
	devQueue queue.DevQueue,
	readyState string,
	fallbackReadyState string,
	logger *slog.Logger,
) *Service {
	if devQueue == nil {
		devQueue = queue.NewMemoryQueue()
	}
	return &Service{
		linear:             linearClient,
		reviewer:           ticketReviewer,
		notifier:           notifySink,
		devQueue:           devQueue,
		pmReviewMode:       "llm",
		readyState:         readyState,
		fallbackReadyState: fallbackReadyState,
		logger:             logger,
	}
}

// SetPMReviewMode switches Stage-1 review/discussion between "queue" (delegate directly to Antigravity, zero free-LLM usage) and "llm".
func (s *Service) SetPMReviewMode(mode string) {
	if strings.EqualFold(strings.TrimSpace(mode), "queue") {
		s.pmReviewMode = "queue"
	} else {
		s.pmReviewMode = "llm"
	}
}

const (
	BotCommentMarker         = "<!-- ai-orchestrator-bot -->"
	AntigravityCommentMarker = "<!-- antigravity-agent -->"
)

// IsBotComment detects comments authored by this orchestrator or Antigravity to prevent infinite loops.
func IsBotComment(body string) bool {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return true
	}
	if strings.Contains(trimmed, BotCommentMarker) || strings.Contains(trimmed, AntigravityCommentMarker) {
		return true
	}
	botPrefixes := []string{
		"### ✅ AI Orchestrator",
		"### 🤖 AI Orchestrator",
		"### 🚀 Antigravity 自動開發",
		"### 🧠 Antigravity",
	}
	for _, p := range botPrefixes {
		if strings.HasPrefix(trimmed, p) {
			return true
		}
	}
	return false
}

// HandleIssueComment processes a human reply on a Linear issue.
// In "queue" mode, delegates directly to Antigravity via Redis Sentinel (zero external LLM calls).
func (s *Service) HandleIssueComment(ctx context.Context, issueID, commentID, parentCommentID, commentBody string) error {
	if IsBotComment(commentBody) {
		return nil
	}

	resolvedParentID := strings.TrimSpace(parentCommentID)
	if resolvedParentID == "" {
		resolvedParentID = strings.TrimSpace(commentID)
	}

	ctx, span := orchTracer.Start(ctx, "orchestrator.handle_comment", trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()
	span.SetAttributes(
		attribute.String("linear.issue_id", issueID),
		attribute.String("orchestrator.pm_review_mode", s.pmReviewMode),
	)

	issue, err := s.linear.GetIssueWithComments(ctx, issueID)
	if err != nil {
		span.RecordError(err)
		if s.pmReviewMode == "queue" {
			// Fallback: still enqueue with webhook metadata so transient Linear GraphQL EOFs never drop a user reply.
			if s.logger != nil {
				s.logger.Warn("orchestrator.comment_fetch_failed_enqueuing_minimal", "issue_id", issueID, "error", err.Error())
			}
			enqueued, qErr := s.devQueue.Enqueue(ctx, queue.DevTask{
				TaskType:        queue.TaskReplyComment,
				IssueID:         issueID,
				CommentID:       commentID,
				ParentCommentID: resolvedParentID,
				CommentBody:     commentBody,
			})
			if qErr != nil {
				span.RecordError(qErr)
				span.SetStatus(codes.Error, qErr.Error())
				return qErr
			}
			if s.logger != nil {
				s.logger.Info("orchestrator.comment_queued_for_antigravity", "issue_id", issueID, "enqueued", enqueued, "minimal_fallback", true)
			}
			return nil
		}
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	if issue.ID == "" {
		return nil
	}
	span.SetAttributes(
		attribute.String("linear.identifier", issue.Identifier),
		attribute.String("linear.state_type", issue.StateType),
	)

	// Skip comment handling for Backlog drafts, or once an issue is Done, Canceled, or Duplicate.
	// Comments on "Todo" / "In Progress" / "In Review" issues are forwarded to Antigravity (e.g. spec discussion, CI failures, or PR feedback).
	stateType := strings.ToLower(strings.TrimSpace(issue.StateType))
	if stateType == "backlog" || stateType == "completed" || stateType == "canceled" || stateType == "duplicate" ||
		strings.EqualFold(strings.TrimSpace(issue.StateName), "Backlog") {
		if s.logger != nil {
			s.logger.Info("orchestrator.comment_skipped_state", "issue", issue.Identifier, "state", issue.StateName, "state_type", issue.StateType)
		}
		return nil
	}

	if s.pmReviewMode == "queue" {
		enqueued, err := s.devQueue.Enqueue(ctx, queue.DevTask{
			TaskType:        queue.TaskReplyComment,
			IssueID:         issue.ID,
			Identifier:      issue.Identifier,
			TeamID:          issue.TeamID,
			Title:           issue.Title,
			Description:     issue.Description,
			IssueState:      issue.StateName,
			IssueStateType:  issue.StateType,
			CommentID:       commentID,
			ParentCommentID: resolvedParentID,
			CommentBody:     commentBody,
			URL:             issue.URL,
		})
		if err != nil {
			span.RecordError(err)
			return err
		}
		if s.logger != nil {
			s.logger.Info("orchestrator.comment_queued_for_antigravity", "issue", issue.Identifier, "enqueued", enqueued)
		}
		return nil
	}

	var hist strings.Builder
	for _, c := range issue.Comments {
		role := "使用者"
		if IsBotComment(c.Body) {
			role = "AI Orchestrator"
		}
		body := strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(c.Body, BotCommentMarker, ""), AntigravityCommentMarker, ""))
		hist.WriteString(fmt.Sprintf("[%s]: %s\n---\n", role, body))
	}

	ticket := reviewer.Ticket{
		ID:                issue.ID,
		Identifier:        issue.Identifier,
		TeamID:            issue.TeamID,
		Title:             issue.Title,
		Description:       issue.Description,
		URL:               issue.URL,
		DiscussionHistory: hist.String(),
	}
	return s.ReviewCreatedIssue(ctx, ticket)
}

// EnqueueInProgressIssue pushes a Stage-2 development task to Redis Sentinel Queue when a Linear issue moves to "In Progress".
func (s *Service) EnqueueInProgressIssue(ctx context.Context, task queue.DevTask) (bool, error) {
	ctx, span := orchTracer.Start(ctx, "orchestrator.enqueue_in_progress", trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()
	span.SetAttributes(
		attribute.String("linear.issue_id", task.IssueID),
		attribute.String("linear.identifier", task.Identifier),
	)

	enqueued, err := s.devQueue.Enqueue(ctx, task)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return false, err
	}
	span.SetAttributes(attribute.Bool("queue.enqueued", enqueued))
	if !enqueued {
		if s.logger != nil {
			s.logger.Info("orchestrator.dev_task_deduplicated", "issue", task.Identifier)
		}
		return false, nil
	}

	branchHint := task.BranchName
	if branchHint == "" {
		branchHint = "feature/" + strings.ToLower(task.Identifier)
	}
	comment := fmt.Sprintf("### 🚀 Antigravity 自動開發已排入佇列\n\n- **任務單號**：`%s` — %s\n- **佇列系統**：Redis Sentinel (`azurlane:dev:queue`)\n- **安全護欄**：Antigravity 領單後將建立分支 `%s`，於容器內完成測試並發起 Pull Request（絕不直推 `main` 或異動正式環境）。\n\n%s",
		task.Identifier, task.Title, branchHint, BotCommentMarker)

	if err := s.linear.AddComment(ctx, task.IssueID, comment); err != nil && s.logger != nil {
		s.logger.Warn("linear.enqueue_comment_failed", "issue", task.Identifier, "error", err.Error())
	}
	if s.notifier != nil {
		_ = s.notifier.Notify(ctx, fmt.Sprintf("[AI Orchestrator] 🚀 %s (%s) 已進入 In Progress，已排入 Antigravity 自動開發佇列", task.Identifier, task.Title))
	}
	if s.logger != nil {
		s.logger.Info("orchestrator.dev_task_enqueued", "issue", task.Identifier, "title", task.Title)
	}
	return true, nil
}

// EnqueueArchiveIssue pushes a zero-LLM archive signal to Redis Sentinel Queue when a Linear issue transitions to Done/Canceled/Duplicate.
func (s *Service) EnqueueArchiveIssue(ctx context.Context, task queue.DevTask) (bool, error) {
	task.TaskType = queue.TaskArchiveIssue
	enqueued, err := s.devQueue.Enqueue(ctx, task)
	if err != nil {
		return false, err
	}
	if s.logger != nil {
		s.logger.Info("orchestrator.archive_issue_enqueued", "issue", task.Identifier, "state", task.IssueState, "enqueued", enqueued)
	}
	return enqueued, nil
}

func (s *Service) PopDevTask(ctx context.Context) (*queue.DevTask, error) {
	return s.devQueue.Pop(ctx)
}

func (s *Service) DevQueueLength(ctx context.Context) (int64, error) {
	return s.devQueue.Length(ctx)
}

// ReviewCreatedIssue runs asynchronously in a background Goroutine after HTTP 200 is returned.
// In "queue" mode, delegates directly to Antigravity via Redis Sentinel without calling external free LLMs.
func (s *Service) ReviewCreatedIssue(ctx context.Context, ticket reviewer.Ticket) error {
	ctx, span := orchTracer.Start(ctx, "orchestrator.review_ticket", trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()
	span.SetAttributes(
		attribute.String("linear.issue_id", ticket.ID),
		attribute.String("linear.identifier", ticket.Identifier),
		attribute.String("linear.team_id", ticket.TeamID),
		attribute.String("orchestrator.pm_review_mode", s.pmReviewMode),
	)

	if s.pmReviewMode == "queue" {
		enqueued, err := s.devQueue.Enqueue(ctx, queue.DevTask{
			TaskType:    queue.TaskReviewIssue,
			IssueID:     ticket.ID,
			Identifier:  ticket.Identifier,
			TeamID:      ticket.TeamID,
			Title:       ticket.Title,
			Description: ticket.Description,
			URL:         ticket.URL,
		})
		if err != nil {
			span.RecordError(err)
			return err
		}
		if s.logger != nil {
			s.logger.Info("orchestrator.issue_queued_for_antigravity_review", "issue", ticket.Identifier, "enqueued", enqueued)
		}
		return nil
	}

	revCtx, revSpan := orchTracer.Start(ctx, "llm.review_ticket", trace.WithSpanKind(trace.SpanKindClient))
	res, err := s.reviewer.ReviewTicket(revCtx, ticket)
	if err != nil {
		revSpan.RecordError(err)
		revSpan.SetStatus(codes.Error, err.Error())
		revSpan.End()
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	revSpan.SetAttributes(attribute.Bool("review.sufficient", res.Sufficient))
	revSpan.End()

	comment := formatComment(res, s.readyState, s.fallbackReadyState)

	cCtx, cSpan := orchTracer.Start(ctx, "linear.add_comment", trace.WithSpanKind(trace.SpanKindClient))
	if err := s.linear.AddComment(cCtx, ticket.ID, comment); err != nil {
		cSpan.RecordError(err)
		cSpan.SetStatus(codes.Error, err.Error())
		cSpan.End()
		span.RecordError(err)
		return err
	}
	cSpan.End()

	if res.Sufficient && ticket.TeamID != "" {
		stCtx, stSpan := orchTracer.Start(ctx, "linear.promote_state", trace.WithSpanKind(trace.SpanKindClient))
		stateID, matched, err := s.linear.FindStateID(stCtx, ticket.TeamID, s.readyState, s.fallbackReadyState)
		if err != nil {
			stSpan.RecordError(err)
			if s.logger != nil {
				s.logger.Warn("linear.find_state_failed", "issue", ticket.Identifier, "error", err.Error())
			}
		} else if stateID != "" {
			stSpan.SetAttributes(attribute.String("linear.target_state", matched))
			if err := s.linear.UpdateIssueState(stCtx, ticket.ID, stateID); err != nil {
				stSpan.RecordError(err)
				if s.logger != nil {
					s.logger.Warn("linear.update_state_failed", "issue", ticket.Identifier, "error", err.Error())
				}
			} else if s.logger != nil {
				s.logger.Info("linear.issue_promoted", "issue", ticket.Identifier, "state", matched)
			}
		}
		stSpan.End()
	}

	if s.notifier != nil {
		statusLabel := "⚠️ 需補充細節"
		if res.Sufficient {
			statusLabel = "✅ 已通過 AI 技術審查"
		}
		_ = s.notifier.Notify(ctx, fmt.Sprintf("[AI Orchestrator] %s %s (%s)\n%s",
			statusLabel, ticket.Identifier, ticket.Title, res.Summary))
	}

	if s.logger != nil {
		s.logger.Info("orchestrator.review_completed",
			"issue", ticket.Identifier,
			"sufficient", res.Sufficient,
		)
	}
	return nil
}

func formatComment(res reviewer.ReviewResult, readyState, fallbackState string) string {
	var sb strings.Builder
	if res.Sufficient {
		sb.WriteString("### ✅ AI Orchestrator 技術審查通過\n\n")
		sb.WriteString(res.Summary + "\n\n")
		if len(res.SuggestedPlan) > 0 {
			sb.WriteString("**建議實作步驟：**\n")
			for _, step := range res.SuggestedPlan {
				sb.WriteString("- " + step + "\n")
			}
		}
		sb.WriteString(fmt.Sprintf("\n> 已自動將狀態推進至 `%s`（或團隊對應狀態 `%s`），可進入開發階段。", readyState, fallbackState))
	} else {
		sb.WriteString("### 🤖 AI Orchestrator 需求澄清建議\n\n")
		sb.WriteString(res.Summary + "\n\n")
		if len(res.MissingDetails) > 0 {
			sb.WriteString("**建議補充以下技術細節，以利進入自動開發：**\n")
			for _, item := range res.MissingDetails {
				sb.WriteString("- [ ] " + item + "\n")
			}
		}
	}
	sb.WriteString("\n" + BotCommentMarker)
	return sb.String()
}
