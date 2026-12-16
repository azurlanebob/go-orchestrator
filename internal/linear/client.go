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

// Client isolates Linear GraphQL API calls behind an interface.
type Client interface {
	AddComment(ctx context.Context, issueID, body string) error
	FindStateID(ctx context.Context, teamID string, preferredNames ...string) (stateID string, matchedName string, err error)
	UpdateIssueState(ctx context.Context, issueID, stateID string) error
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

func (c *GraphQLClient) do(ctx context.Context, query string, variables map[string]any) (json.RawMessage, error) {
	payload, err := json.Marshal(map[string]any{
		"query":     query,
		"variables": variables,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", c.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode linear response (status %d): %w", resp.StatusCode, err)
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
