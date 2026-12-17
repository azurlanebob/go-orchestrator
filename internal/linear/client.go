package linear

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// CommentItem represents a single comment in a Linear issue discussion thread.
type CommentItem struct {
	ID        string
	Body      string
	Author    string
	CreatedAt string
}

// IssueDetails holds full issue metadata and chronological comments for multi-turn review.
type IssueDetails struct {
	ID          string
	Identifier  string
	TeamID      string
	Title       string
	Description string
	URL         string
	StateName   string
	StateType   string
	Comments    []CommentItem
}

// Client isolates Linear GraphQL API calls behind an interface.
type Client interface {
	AddComment(ctx context.Context, issueID, body string) error
	FindStateID(ctx context.Context, teamID string, preferredNames ...string) (stateID string, matchedName string, err error)
	UpdateIssueState(ctx context.Context, issueID, stateID string) error
	GetIssueWithComments(ctx context.Context, issueID string) (IssueDetails, error)
}

type GraphQLClient struct {
	apiKey     string
	endpoint   string
	httpClient *http.Client
}

func NewGraphQLClient(apiKey string) *GraphQLClient {
	return &GraphQLClient{
		apiKey:   apiKey,
		endpoint: "https://api.linear.app/graphql",
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
}

func (c *GraphQLClient) AddComment(ctx context.Context, issueID, body string) error {
	const mutation = `
		mutation($input: CommentCreateInput!) {
			commentCreate(input: $input) {
				success
			}
		}
	`
	_, err := c.do(ctx, mutation, map[string]any{
		"input": map[string]any{
			"issueId": issueID,
			"body":    body,
		},
	})
	return err
}

func (c *GraphQLClient) FindStateID(ctx context.Context, teamID string, preferredNames ...string) (string, string, error) {
	const query = `
		query($id: String!) {
			team(id: $id) {
				states {
					nodes { id name }
				}
			}
		}
	`
	raw, err := c.do(ctx, query, map[string]any{"id": teamID})
	if err != nil {
		return "", "", err
	}
	var resp struct {
		Team struct {
			States struct {
				Nodes []struct {
					ID   string `json:"id"`
					Name string `json:"name"`
				} `json:"nodes"`
			} `json:"states"`
		} `json:"team"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return "", "", err
	}
	for _, want := range preferredNames {
		if want == "" {
			continue
		}
		for _, node := range resp.Team.States.Nodes {
			if strings.EqualFold(node.Name, want) {
				return node.ID, node.Name, nil
			}
		}
	}
	return "", "", nil
}

func (c *GraphQLClient) UpdateIssueState(ctx context.Context, issueID, stateID string) error {
	const mutation = `
		mutation($id: String!, $input: IssueUpdateInput!) {
			issueUpdate(id: $id, input: $input) {
				success
			}
		}
	`
	_, err := c.do(ctx, mutation, map[string]any{
		"id":    issueID,
		"input": map[string]any{"stateId": stateID},
	})
	return err
}

func (c *GraphQLClient) GetIssueWithComments(ctx context.Context, issueID string) (IssueDetails, error) {
	const query = `
		query($id: String!) {
			issue(id: $id) {
				id
				identifier
				title
				description
				url
				team { id }
				state { name type }
				comments(first: 30) {
					nodes {
						id
						body
						createdAt
						user { name }
					}
				}
			}
		}
	`
	raw, err := c.do(ctx, query, map[string]any{"id": issueID})
	if err != nil {
		return IssueDetails{}, err
	}
	var resp struct {
		Issue struct {
			ID          string `json:"id"`
			Identifier  string `json:"identifier"`
			Title       string `json:"title"`
			Description string `json:"description"`
			URL         string `json:"url"`
			Team        struct {
				ID string `json:"id"`
			} `json:"team"`
			State struct {
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"state"`
			Comments struct {
				Nodes []struct {
					ID        string `json:"id"`
					Body      string `json:"body"`
					CreatedAt string `json:"createdAt"`
					User      struct {
						Name string `json:"name"`
					} `json:"user"`
				} `json:"nodes"`
			} `json:"comments"`
		} `json:"issue"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return IssueDetails{}, err
	}
	out := IssueDetails{
		ID:          resp.Issue.ID,
		Identifier:  resp.Issue.Identifier,
		TeamID:      resp.Issue.Team.ID,
		Title:       resp.Issue.Title,
		Description: resp.Issue.Description,
		URL:         resp.Issue.URL,
		StateName:   resp.Issue.State.Name,
		StateType:   resp.Issue.State.Type,
	}
	for _, n := range resp.Issue.Comments.Nodes {
		out.Comments = append(out.Comments, CommentItem{
			ID:        n.ID,
			Body:      n.Body,
			Author:    n.User.Name,
			CreatedAt: n.CreatedAt,
		})
	}
	return out, nil
}

func (c *GraphQLClient) do(ctx context.Context, query string, variables map[string]any) (json.RawMessage, error) {
	payload, err := json.Marshal(map[string]any{
		"query":     query,
		"variables": variables,
	})
	if err != nil {
		return nil, err
	}

	var lastErr error
	backoffs := []time.Duration{0, 300 * time.Millisecond, 900 * time.Millisecond}

	for attempt, wait := range backoffs {
		if wait > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", c.apiKey)
		req.Header.Set("Content-Type", "application/json")
		if attempt > 0 {
			// Force a fresh TCP/TLS connection on retry to avoid stale keep-alive EOFs
			req.Close = true
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		var envelope struct {
			Data   json.RawMessage `json:"data"`
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&envelope)
		_ = resp.Body.Close()
		if decErr != nil {
			lastErr = fmt.Errorf("decode linear response (status %d): %w", resp.StatusCode, decErr)
			if resp.StatusCode >= 500 || resp.StatusCode == 0 {
				continue
			}
			return nil, lastErr
		}
		if resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("linear api transient status %d", resp.StatusCode)
			continue
		}
		if resp.StatusCode >= 400 || len(envelope.Errors) > 0 {
			msg := fmt.Sprintf("status %d", resp.StatusCode)
			if len(envelope.Errors) > 0 {
				msg = envelope.Errors[0].Message
			}
			return nil, fmt.Errorf("linear api error: %s", msg)
		}
		return envelope.Data, nil
	}

	return nil, lastErr
}
