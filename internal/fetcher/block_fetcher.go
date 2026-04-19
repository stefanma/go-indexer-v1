package fetcher

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"go-indexer-v1/internal/chain"
	"go-indexer-v1/internal/model"
	"go-indexer-v1/internal/parser"
	"go-indexer-v1/internal/queue"
	"go-indexer-v1/internal/reorg"
	"go-indexer-v1/internal/store"
	"go-indexer-v1/internal/worker"
)

type Config struct {
	StartBlock      uint64
	BatchSize       uint64
	Concurrency     int
	Confirmations   uint64
	PollInterval    time.Duration
	ReceiptParallel int
}

type Indexer struct {
	chain         chain.Client
	store         store.IndexStore
	reorg         *reorg.Handler
	cfg           Config
	logger        *log.Logger
	publisher     queue.Publisher
	publishTopic  string
	startMu       sync.Mutex
	scanMu        sync.Mutex
	lastHeadEvent uint64
}

func NewIndexer(chainClient chain.Client, indexStore store.IndexStore, cfg Config, logger *log.Logger, publisher queue.Publisher, publishTopic string) *Indexer {
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 10
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 3 * time.Second
	}
	if cfg.ReceiptParallel <= 0 {
		cfg.ReceiptParallel = 20
	}
	if publisher == nil {
		publisher = queue.NoopPublisher{}
	}
	return &Indexer{
		chain:        chainClient,
		store:        indexStore,
		reorg:        reorg.NewHandler(chainClient, indexStore),
		cfg:          cfg,
		logger:       logger,
		publisher:    publisher,
		publishTopic: publishTopic,
	}
}

func (i *Indexer) Run(ctx context.Context) error {
	i.startMu.Lock()
	defer i.startMu.Unlock()

	ticker := time.NewTicker(i.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if err := i.SyncToLatest(ctx); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (i *Indexer) ScanRange(ctx context.Context, start, end uint64) error {
	if end < start {
		return fmt.Errorf("invalid range start=%d end=%d", start, end)
	}
	i.scanMu.Lock()
	defer i.scanMu.Unlock()
	return i.scanRange(ctx, start, end)
}

func (i *Indexer) SyncToLatest(ctx context.Context) error {
	i.scanMu.Lock()
	defer i.scanMu.Unlock()
	return i.scanOnce(ctx)
}

func (i *Indexer) SyncToHeadEvent(ctx context.Context, head uint64) error {
	i.scanMu.Lock()
	defer i.scanMu.Unlock()
	if head <= i.lastHeadEvent {
		return nil
	}
	i.lastHeadEvent = head
	return i.scanOnce(ctx)
}

func (i *Indexer) scanOnce(ctx context.Context) error {
	latest, err := i.chain.LatestBlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("get latest block: %w", err)
	}
	if latest <= i.cfg.Confirmations {
		return nil
	}
	target := latest - i.cfg.Confirmations

	checkpoint, err := i.store.LatestIndexed(ctx)
	if err != nil {
		return fmt.Errorf("read checkpoint: %w", err)
	}
	start := checkpoint + 1
	if start < i.cfg.StartBlock {
		start = i.cfg.StartBlock
	}
	if start > target {
		return nil
	}

	return i.scanRange(ctx, start, target)
}

func (i *Indexer) scanRange(ctx context.Context, start, end uint64) error {
	for from := start; from <= end; {
		to := from + i.cfg.BatchSize - 1
		if to > end {
			to = end
		}
		if err := i.scanBatch(ctx, from, to); err != nil {
			return err
		}
		from = to + 1
	}
	return nil
}

func (i *Indexer) scanBatch(ctx context.Context, from, to uint64) error {
	results := make(map[uint64]model.Block, to-from+1)
	mu := sync.Mutex{}

	tasks := make([]worker.Task, 0, int(to-from+1))
	for n := from; n <= to; n++ {
		number := n
		tasks = append(tasks, func(ctx context.Context) error {
			block, err := i.fetchBlock(ctx, number)
			if err != nil {
				return err
			}
			mu.Lock()
			results[number] = block
			mu.Unlock()
			return nil
		})
	}
	if err := worker.Run(ctx, i.cfg.Concurrency, tasks); err != nil {
		return fmt.Errorf("fetch block batch [%d,%d]: %w", from, to, err)
	}

	ordered := make([]uint64, 0, len(results))
	for n := range results {
		ordered = append(ordered, n)
	}
	sort.Slice(ordered, func(a, b int) bool { return ordered[a] < ordered[b] })

	for _, number := range ordered {
		block := results[number]
		if err := i.reorg.EnsureCanonical(ctx, block); err != nil {
			return fmt.Errorf("reorg ensure block=%d: %w", number, err)
		}
		if err := i.store.SaveBlock(ctx, block); err != nil {
			return fmt.Errorf("save block=%d: %w", number, err)
		}
		if err := i.store.SetLatestIndexed(ctx, number); err != nil {
			return fmt.Errorf("set latest=%d: %w", number, err)
		}
		if err := i.publishIndexedBlock(ctx, block); err != nil {
			return fmt.Errorf("publish block=%d: %w", number, err)
		}
	}

	if i.logger != nil {
		i.logger.Printf("indexed blocks [%d,%d]", from, to)
	}
	return nil
}

func (i *Indexer) publishIndexedBlock(ctx context.Context, block model.Block) error {
	if i.publishTopic == "" {
		return nil
	}
	payload, err := json.Marshal(map[string]any{
		"number":       block.Number,
		"hash":         block.Hash,
		"parentHash":   block.ParentHash,
		"timestamp":    block.Timestamp,
		"txCount":      len(block.Transactions),
		"logCount":     len(block.Logs),
		"publishedAt":  time.Now().UTC().Format(time.RFC3339),
		"service":      "go-indexer-v1",
		"eventType":    "indexed_block",
		"confirmations": i.cfg.Confirmations,
	})
	if err != nil {
		return err
	}
	return i.publisher.Publish(ctx, i.publishTopic, payload)
}

func (i *Indexer) fetchBlock(ctx context.Context, number uint64) (model.Block, error) {
	block, err := i.chain.GetBlockByNumber(ctx, number)
	if err != nil {
		return model.Block{}, err
	}
	timestamp, err := chain.HexToUint64(block.Timestamp)
	if err != nil {
		return model.Block{}, fmt.Errorf("parse block timestamp: %w", err)
	}

	receipts := make(map[string]*chain.Receipt, len(block.Transactions))
	mu := sync.Mutex{}
	tasks := make([]worker.Task, 0, len(block.Transactions))

	for _, tx := range block.Transactions {
		txHash := tx.Hash
		tasks = append(tasks, func(ctx context.Context) error {
			receipt, err := i.chain.GetTransactionReceipt(ctx, txHash)
			if err != nil {
				return err
			}
			mu.Lock()
			receipts[txHash] = receipt
			mu.Unlock()
			return nil
		})
	}

	if err := worker.Run(ctx, i.cfg.ReceiptParallel, tasks); err != nil {
		return model.Block{}, fmt.Errorf("fetch receipts block=%d: %w", number, err)
	}

	txs, err := parser.ParseTransactions(block, receipts)
	if err != nil {
		return model.Block{}, err
	}
	logs, err := parser.ParseLogs(block, receipts)
	if err != nil {
		return model.Block{}, err
	}

	return model.Block{
		Number:       number,
		Hash:         block.Hash,
		ParentHash:   block.ParentHash,
		Timestamp:    timestamp,
		Transactions: txs,
		Logs:         logs,
	}, nil
}
