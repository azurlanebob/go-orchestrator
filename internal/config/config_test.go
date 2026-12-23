package config

import "testing"

func TestSemanticEnvAndFiltersDeprecatedGptproto(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "")
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("LLM_FALLBACK_1_BASE_URL", "https://api.gptproto.com/v1")
	t.Setenv("LLM_FALLBACK_1_API_KEY", "deprecated-key")
	t.Setenv("LLM_FALLBACK_1_NAME", "gptproto")
	t.Setenv("GROQ_API_KEY", "groq-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	cfg := Load()

	if len(cfg.LLMEndpoints) != 2 {
		t.Fatalf("expected 2 endpoints (gptproto excluded), got %d: %+v", len(cfg.LLMEndpoints), cfg.LLMEndpoints)
	}
	if cfg.LLMEndpoints[0].Name != "groq" || cfg.LLMEndpoints[0].APIKey != "groq-key" {
		t.Fatalf("expected first endpoint groq, got %+v", cfg.LLMEndpoints[0])
	}
	if cfg.LLMEndpoints[1].Name != "openrouter" || cfg.LLMEndpoints[1].APIKey != "openrouter-key" {
		t.Fatalf("expected second endpoint openrouter, got %+v", cfg.LLMEndpoints[1])
	}
}
