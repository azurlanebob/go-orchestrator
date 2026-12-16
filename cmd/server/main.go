package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/azurlanebob/go-orchestrator/internal/config"
	httpapi "github.com/azurlanebob/go-orchestrator/internal/http"
	"github.com/azurlanebob/go-orchestrator/internal/linear"
	"github.com/azurlanebob/go-orchestrator/internal/notifier"
	"github.com/azurlanebob/go-orchestrator/internal/orchestrator"
	"github.com/azurlanebob/go-orchestrator/internal/reviewer"
	"github.com/azurlanebob/go-orchestrator/internal/telemetry"
)

func main() {
	cfg := config.Load()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	shutdownTracer, err := telemetry.InitTracer(context.Background(), cfg.ServiceName, cfg.AppEnv, cfg.OtelEndpoint, cfg.NewRelicLicenseKey, logger)
	if err != nil {
		logger.Warn("otel.init_failed", "error", err.Error())
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutCtx)
		}()
	}

	linearClient := linear.NewGraphQLClient(cfg.LinearAPIKey)

	var rev reviewer.TicketReviewer
	if cfg.LLMBaseURL != "" && cfg.LLMAPIKey != "" {
		rev = reviewer.NewOpenAICompatibleReviewer(cfg.LLMBaseURL, cfg.LLMAPIKey, cfg.LLMModel)
		logger.Info("reviewer.llm_enabled", "base_url", cfg.LLMBaseURL, "model", cfg.LLMModel)
	} else {
		rev = reviewer.HeuristicReviewer{}
		logger.Info("reviewer.heuristic_fallback_enabled")
	}

	var notifySink notifier.Notifier = notifier.NoopNotifier{}
	if cfg.SlackWebhookURL != "" {
		notifySink = notifier.NewSlackNotifier(cfg.SlackWebhookURL)
		logger.Info("notifier.slack_enabled")
	}

	orchSvc := orchestrator.NewService(
		linearClient,
		rev,
		notifySink,
		cfg.LinearReadyState,
		cfg.LinearFallbackReadyState,
		logger,
	)
	handler := httpapi.NewHandler(orchSvc, cfg.LinearWebhookSecret, logger)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("server.starting", "addr", srv.Addr, "service", cfg.ServiceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server.listen_failed", "error", err.Error())
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	logger.Info("server.shutting_down")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
