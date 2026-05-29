package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/kafkahook/engine/config"
	"github.com/kafkahook/engine/internal/api"
	"github.com/kafkahook/engine/internal/consumer"
	"github.com/kafkahook/engine/internal/delivery"
	"github.com/kafkahook/engine/internal/kafkaadmin"
	"github.com/kafkahook/engine/internal/pipeline"
	"github.com/kafkahook/engine/internal/runtime"
	"github.com/kafkahook/engine/internal/scheduler"
	"github.com/kafkahook/engine/internal/store"
	"github.com/kafkahook/engine/internal/topicregistry"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Sprintf("main: load config: %v", err))
	}

	logger, err := zap.NewProduction()
	if err != nil {
		panic(fmt.Sprintf("main: init logger: %v", err))
	}
	defer func() { _ = logger.Sync() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, err := connectPostgres(cfg.PostgresDSN)
	if err != nil {
		panic(fmt.Sprintf("main: connect postgres: %v", err))
	}
	defer db.Close()

	if err := runMigrations(cfg.PostgresDSN); err != nil {
		panic(fmt.Sprintf("main: run migrations: %v", err))
	}

	redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = redisClient.Close() }()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		panic(fmt.Sprintf("main: connect redis: %v", err))
	}

	st := store.NewPostgresStore(db)
	brokers := strings.Split(cfg.KafkaBrokers, ",")
	kafkaClient := kafkaadmin.NewClient(brokers)

	consumerCh := make(chan consumer.ConsumerMessage, 100)
	deliveryCh := make(chan delivery.DeliveryMessage, 100)
	scheduledOut := make(chan scheduler.ScheduledMessage, 100)

	sched := scheduler.New(redisClient, scheduledOut, logger)
	deliveryPool := delivery.NewPool(st, sched, logger, deliveryCh)
	consumerMgr := consumer.NewManager(brokers, cfg.KafkaGroupID, cfg.KafkaConsumerMode, consumerCh, logger)
	runtimeCtrl := runtime.NewController(ctx, consumerMgr, deliveryPool, cfg.DeliveryWorkerMax)
	registry := topicregistry.NewRegistry(st, kafkaClient, cfg.KafkaAutoImport, runtimeCtrl)

	if _, err := registry.Bootstrap(ctx); err != nil {
		panic(fmt.Sprintf("main: bootstrap topics: %v", err))
	}

	router := api.NewRouter(st, sched, registry, kafkaClient, cfg.CORSAllowedOrigins)
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.APIPort),
		Handler: router,
	}

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("starting api server", zap.Int("port", cfg.APIPort))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("api server failed", zap.Error(err))
			cancel()
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		pipeline.Run(ctx, consumerCh, deliveryCh, sched, logger)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		bridgeScheduledToDelivery(ctx, scheduledOut, deliveryCh)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := sched.Run(ctx); err != nil && ctx.Err() == nil {
			logger.Error("scheduler stopped", zap.Error(err))
			cancel()
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("shutdown signal received", zap.String("signal", sig.String()))
	case <-ctx.Done():
		logger.Info("context cancelled, shutting down")
	}

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("api server shutdown failed", zap.Error(err))
	}

	consumerMgr.Stop()
	deliveryPool.Stop()
	wg.Wait()
	logger.Info("shutdown complete")
}

func bridgeScheduledToDelivery(ctx context.Context, in <-chan scheduler.ScheduledMessage, out chan<- delivery.DeliveryMessage) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-in:
			if !ok {
				return
			}
			attempt := msg.AttemptNumber
			if attempt < 1 {
				attempt = 1
			}
			select {
			case out <- delivery.DeliveryMessage{
				Topic:         msg.Topic,
				MessageID:     msg.MessageID,
				Message:       msg.Message,
				AttemptNumber: attempt,
			}:
			case <-ctx.Done():
				return
			}
		}
	}
}

func connectPostgres(dsn string) (*sqlx.DB, error) {
	db, err := sqlx.Connect("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("main.connectPostgres: connect: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("main.connectPostgres: ping: %w", err)
	}

	return db, nil
}

func runMigrations(dsn string) error {
	m, err := migrate.New("file://migrations", dsn)
	if err != nil {
		return fmt.Errorf("main.runMigrations: create migrator: %w", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("main.runMigrations: up: %w", err)
	}

	return nil
}
