package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"go-indexer-v1/internal/api"
	"go-indexer-v1/internal/chain"
	"go-indexer-v1/internal/config"
	"go-indexer-v1/internal/fetcher"
	"go-indexer-v1/internal/queue"
	"go-indexer-v1/internal/store"
)

func main() {
	cfg := config.Load()
	logger := log.New(os.Stdout, "[indexer] ", log.LstdFlags|log.Lshortfile)

	var (
		indexStore store.IndexStore
		err        error
		pgStore    *store.PostgresStore
	)
	switch strings.ToLower(cfg.StoreBackend) {
	case "postgres":
		pgStore, err = store.NewPostgresStore(context.Background(), cfg.PostgresDSN)
		if err != nil {
			logger.Fatalf("init postgres store: %v", err)
		}
		indexStore = pgStore
	default:
		indexStore, err = store.NewFileStore(cfg.StorePath)
		if err != nil {
			logger.Fatalf("init file store: %v", err)
		}
	}
	if pgStore != nil {
		defer pgStore.Close()
	}

	var publisher queue.Publisher = queue.NoopPublisher{}
	if strings.TrimSpace(cfg.KafkaBrokers) != "" {
		publisher = queue.NewKafkaPublisher(cfg.KafkaBrokers)
		defer publisher.Close()
	}

	chainClient := chain.NewRPCClient(cfg.RPCEndpoint, cfg.RPCTimeout)
	indexer := fetcher.NewIndexer(chainClient, indexStore, fetcher.Config{
		StartBlock:      cfg.StartBlock,
		BatchSize:       cfg.BatchSize,
		Concurrency:     cfg.Concurrency,
		Confirmations:   cfg.Confirmations,
		PollInterval:    cfg.PollInterval,
		ReceiptParallel: cfg.ReceiptParallel,
	}, logger, publisher, cfg.KafkaTopic)

	server := api.NewServer(indexStore, indexer)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		logger.Printf("http server listening on %s", cfg.HTTPAddr)
		if err := http.ListenAndServe(cfg.HTTPAddr, server.Handler()); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("http server: %v", err)
		}
	}()

	if cfg.WSRPCURL != "" {
		ws := chain.NewHeadSubscriber(cfg.WSRPCURL)
		go func() {
			logger.Printf("ws subscriber started: %s", cfg.WSRPCURL)
			err := ws.Run(ctx, func(ctx context.Context, head uint64) error {
				return indexer.SyncToHeadEvent(ctx, head)
			})
			if err != nil && err != context.Canceled {
				logger.Printf("ws subscriber stopped with error: %v", err)
			}
		}()
	}

	logger.Printf("indexer started, rpc=%s", cfg.RPCEndpoint)
	if err := indexer.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatalf("indexer run failed: %v", err)
	}
	logger.Println("indexer stopped")

}
