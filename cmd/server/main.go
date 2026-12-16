package main

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/azurlanebob/go-orchestrator/internal/queue"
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
	if cfg.PMReviewMode == "queue" {
		rev = reviewer.HeuristicReviewer{}
		logger.Info("reviewer.delegated_to_antigravity_queue", "mode", "queue", "free_llm_reserved_for", "go-chat")
	} else if len(cfg.LLMEndpoints) > 0 {
		chain := make([]reviewer.NamedReviewer, 0, len(cfg.LLMEndpoints))
		names := make([]string, 0, len(cfg.LLMEndpoints))
		for _, ep := range cfg.LLMEndpoints {
			chain = append(chain, reviewer.NamedReviewer{
				Name:     ep.Name,
				Model:    ep.Model,
				Reviewer: reviewer.NewOpenAICompatibleReviewer(ep.BaseURL, ep.APIKey, ep.Model),
			})
			names = append(names, fmt.Sprintf("%s(%s)", ep.Name, ep.Model))
		}
		if len(chain) == 1 {
			rev = chain[0].Reviewer
			logger.Info("reviewer.llm_enabled", "provider", chain[0].Name, "model", chain[0].Model)
		} else {
			rev = reviewer.NewFallbackReviewer(chain, cfg.LLMFallbackCooldown, logger)
			logger.Info("reviewer.fallback_router_enabled", "chain", names, "cooldown_sec", int(cfg.LLMFallbackCooldown.Seconds()))
		}
	} else {
		rev = reviewer.HeuristicReviewer{}
		logger.Info("reviewer.heuristic_fallback_enabled")
	}

	var notifySink notifier.Notifier = notifier.NoopNotifier{}
	if cfg.SlackWebhookURL != "" {
		notifySink = notifier.NewSlackNotifier(cfg.SlackWebhookURL)
		logger.Info("notifier.slack_enabled")
	}

	var devQueue queue.DevQueue
	if len(cfg.RedisSentinelHosts) > 0 {
		rq, err := queue.NewRedisSentinelQueue(cfg.RedisMasterName, cfg.RedisSentinelHosts, cfg.RedisPassword, cfg.DevQueueKey)
		if err != nil {
			logger.Warn("dev_queue.redis_connect_failed_using_memory", "error", err.Error())
			devQueue = queue.NewMemoryQueue()
		} else {
			defer rq.Close()
			devQueue = rq
			logger.Info("dev_queue.redis_sentinel_connected", "master", cfg.RedisMasterName, "key", cfg.DevQueueKey)
		}
	} else {
		devQueue = queue.NewMemoryQueue()
		logger.Info("dev_queue.memory_enabled")
	}

	orchSvc := orchestrator.NewService(
		linearClient,
		rev,
		notifySink,
		devQueue,
		cfg.LinearReadyState,
		cfg.LinearFallbackReadyState,
		logger,
	)
	orchSvc.SetPMReviewMode(cfg.PMReviewMode)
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
