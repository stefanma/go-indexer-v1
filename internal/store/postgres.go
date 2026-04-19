package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go-indexer-v1/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type IndexStore interface {
	SaveBlock(ctx context.Context, block model.Block) error
	GetBlockMeta(ctx context.Context, number uint64) (model.BlockMeta, bool, error)
	GetBlock(ctx context.Context, number uint64) (model.Block, bool, error)
	GetTransaction(ctx context.Context, hash string) (model.Transaction, bool, error)
	QueryEvents(ctx context.Context, f EventFilter) ([]model.EventLog, error)
	LatestIndexed(ctx context.Context) (uint64, error)
	SetLatestIndexed(ctx context.Context, number uint64) error
	RollbackFrom(ctx context.Context, number uint64) error
	CheckAndStoreIdempotency(ctx context.Context, key string, payloadHash string, response []byte) (hit bool, cached []byte, err error)
}

type EventFilter struct {
	Address string
	Topic0  string
	From    uint64
	To      uint64
	Limit   int
}

type idempotencyRecord struct {
	PayloadHash string `json:"payloadHash"`
	Response    []byte `json:"response"`
}

type snapshot struct {
	Blocks       map[uint64]model.Block       `json:"blocks"`
	TxIndex      map[string]model.Transaction `json:"txIndex"`
	EventIndex   map[string][]model.EventLog  `json:"eventIndex"`
	Latest       uint64                       `json:"latest"`
	Idempotency  map[string]idempotencyRecord `json:"idempotency"`
	UpdatedAtUTC string                       `json:"updatedAtUtc"`
}

type FileStore struct {
	mu          sync.RWMutex
	path        string
	blocks      map[uint64]model.Block
	txIndex     map[string]model.Transaction
	eventIndex  map[string][]model.EventLog
	latest      uint64
	idempotency map[string]idempotencyRecord
}

func NewFileStore(path string) (*FileStore, error) {
	s := &FileStore{
		path:        path,
		blocks:      make(map[uint64]model.Block),
		txIndex:     make(map[string]model.Transaction),
		eventIndex:  make(map[string][]model.EventLog),
		idempotency: make(map[string]idempotencyRecord),
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *FileStore) SaveBlock(_ context.Context, block model.Block) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.blocks[block.Number]; ok {
		if existing.Hash == block.Hash {
			return nil
		}
		if err := s.deleteBlockIndexes(existing); err != nil {
			return err
		}
	}

	s.blocks[block.Number] = block
	for _, tx := range block.Transactions {
		s.txIndex[tx.Hash] = tx
	}
	for _, lg := range block.Logs {
		s.eventIndex[lg.Address] = append(s.eventIndex[lg.Address], lg)
	}
	if block.Number > s.latest {
		s.latest = block.Number
	}
	return s.flushLocked()
}

func (s *FileStore) GetBlockMeta(_ context.Context, number uint64) (model.BlockMeta, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	block, ok := s.blocks[number]
	if !ok {
		return model.BlockMeta{}, false, nil
	}
	return model.BlockMeta{
		Number:     block.Number,
		Hash:       block.Hash,
		ParentHash: block.ParentHash,
	}, true, nil
}

func (s *FileStore) GetBlock(_ context.Context, number uint64) (model.Block, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	block, ok := s.blocks[number]
	return block, ok, nil
}

func (s *FileStore) GetTransaction(_ context.Context, hash string) (model.Transaction, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tx, ok := s.txIndex[hash]
	return tx, ok, nil
}

func (s *FileStore) QueryEvents(_ context.Context, f EventFilter) ([]model.EventLog, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	events := s.eventIndex[f.Address]
	if f.Limit <= 0 {
		f.Limit = 100
	}
	out := make([]model.EventLog, 0, f.Limit)
	for _, lg := range events {
		if f.Topic0 != "" {
			if len(lg.Topics) == 0 || lg.Topics[0] != f.Topic0 {
				continue
			}
		}
		if f.From > 0 && lg.BlockNumber < f.From {
			continue
		}
		if f.To > 0 && lg.BlockNumber > f.To {
			continue
		}
		out = append(out, lg)
		if len(out) >= f.Limit {
			break
		}
	}
	return out, nil
}

func (s *FileStore) LatestIndexed(_ context.Context) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.latest, nil
}

func (s *FileStore) SetLatestIndexed(_ context.Context, number uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latest = number
	return s.flushLocked()
}

func (s *FileStore) RollbackFrom(_ context.Context, number uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for n, b := range s.blocks {
		if n >= number {
			if err := s.deleteBlockIndexes(b); err != nil {
				return err
			}
			delete(s.blocks, n)
		}
	}

	var newLatest uint64
	for n := range s.blocks {
		if n > newLatest {
			newLatest = n
		}
	}
	s.latest = newLatest
	return s.flushLocked()
}

func (s *FileStore) CheckAndStoreIdempotency(_ context.Context, key string, payloadHash string, response []byte) (bool, []byte, error) {
	if key == "" {
		return false, nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if rec, ok := s.idempotency[key]; ok {
		if rec.PayloadHash != payloadHash {
			return false, nil, errors.New("idempotency key reused with different payload")
		}
		return true, rec.Response, nil
	}

	s.idempotency[key] = idempotencyRecord{
		PayloadHash: payloadHash,
		Response:    response,
	}
	return false, nil, s.flushLocked()
}

func (s *FileStore) deleteBlockIndexes(block model.Block) error {
	for _, tx := range block.Transactions {
		delete(s.txIndex, tx.Hash)
	}

	for _, lg := range block.Logs {
		evs := s.eventIndex[lg.Address]
		if len(evs) == 0 {
			continue
		}
		next := evs[:0]
		for _, e := range evs {
			if e.BlockNumber == lg.BlockNumber && e.TxHash == lg.TxHash && e.LogIndex == lg.LogIndex {
				continue
			}
			next = append(next, e)
		}
		s.eventIndex[lg.Address] = next
	}
	return nil
}

func (s *FileStore) load() error {
	if _, err := os.Stat(s.path); errors.Is(err, os.ErrNotExist) {
		return nil
	}

	data, err := os.ReadFile(s.path)
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("unmarshal snapshot: %w", err)
	}

	if snap.Blocks != nil {
		s.blocks = snap.Blocks
	}
	if snap.TxIndex != nil {
		s.txIndex = snap.TxIndex
	}
	if snap.EventIndex != nil {
		s.eventIndex = snap.EventIndex
	}
	if snap.Idempotency != nil {
		s.idempotency = snap.Idempotency
	}
	s.latest = snap.Latest
	return nil
}

func (s *FileStore) flushLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("mkdir snapshot dir: %w", err)
	}

	snap := snapshot{
		Blocks:       s.blocks,
		TxIndex:      s.txIndex,
		EventIndex:   s.eventIndex,
		Latest:       s.latest,
		Idempotency:  s.idempotency,
		UpdatedAtUTC: time.Now().UTC().Format(time.RFC3339),
	}

	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	return os.WriteFile(s.path, data, 0o644)
}

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	if dsn == "" {
		return nil, errors.New("empty postgres dsn")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	s := &PostgresStore{pool: pool}
	if err := s.initSchema(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *PostgresStore) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *PostgresStore) initSchema(ctx context.Context) error {
	ddl := `
CREATE TABLE IF NOT EXISTS blocks (
  number BIGINT PRIMARY KEY,
  hash TEXT NOT NULL,
  parent_hash TEXT NOT NULL,
  ts BIGINT NOT NULL,
  data JSONB NOT NULL
);
CREATE TABLE IF NOT EXISTS transactions (
  hash TEXT PRIMARY KEY,
  block_number BIGINT NOT NULL,
  block_hash TEXT NOT NULL,
  from_addr TEXT NOT NULL,
  to_addr TEXT NOT NULL,
  value TEXT NOT NULL,
  nonce BIGINT NOT NULL,
  gas BIGINT NOT NULL,
  gas_price TEXT NOT NULL,
  status BIGINT NOT NULL,
  data JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_transactions_block_number ON transactions(block_number);
CREATE TABLE IF NOT EXISTS event_logs (
  tx_hash TEXT NOT NULL,
  log_index BIGINT NOT NULL,
  block_number BIGINT NOT NULL,
  block_hash TEXT NOT NULL,
  address TEXT NOT NULL,
  topic0 TEXT NOT NULL,
  topics JSONB NOT NULL,
  data TEXT NOT NULL,
  removed BOOLEAN NOT NULL,
  raw JSONB NOT NULL,
  PRIMARY KEY (tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_event_logs_address_block ON event_logs(address, block_number);
CREATE INDEX IF NOT EXISTS idx_event_logs_topic0 ON event_logs(topic0);
CREATE TABLE IF NOT EXISTS checkpoints (
  id SMALLINT PRIMARY KEY,
  latest_indexed BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS idempotency_records (
  k TEXT PRIMARY KEY,
  payload_hash TEXT NOT NULL,
  response BYTEA NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`
	_, err := s.pool.Exec(ctx, ddl)
	return err
}

func (s *PostgresStore) SaveBlock(ctx context.Context, block model.Block) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	blockJSON, err := json.Marshal(block)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO blocks(number, hash, parent_hash, ts, data)
VALUES($1, $2, $3, $4, $5)
ON CONFLICT(number) DO UPDATE
SET hash = EXCLUDED.hash, parent_hash = EXCLUDED.parent_hash, ts = EXCLUDED.ts, data = EXCLUDED.data
`, int64(block.Number), block.Hash, block.ParentHash, int64(block.Timestamp), blockJSON)
	if err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `DELETE FROM transactions WHERE block_number = $1`, int64(block.Number)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM event_logs WHERE block_number = $1`, int64(block.Number)); err != nil {
		return err
	}

	for _, t := range block.Transactions {
		txJSON, err := json.Marshal(t)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO transactions(hash, block_number, block_hash, from_addr, to_addr, value, nonce, gas, gas_price, status, data)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT(hash) DO UPDATE
SET block_number=EXCLUDED.block_number, block_hash=EXCLUDED.block_hash, from_addr=EXCLUDED.from_addr, to_addr=EXCLUDED.to_addr,
    value=EXCLUDED.value, nonce=EXCLUDED.nonce, gas=EXCLUDED.gas, gas_price=EXCLUDED.gas_price, status=EXCLUDED.status, data=EXCLUDED.data
`, t.Hash, int64(t.BlockNumber), t.BlockHash, t.From, t.To, t.Value, int64(t.Nonce), int64(t.Gas), t.GasPrice, int64(t.Status), txJSON)
		if err != nil {
			return err
		}
	}

	for _, lg := range block.Logs {
		raw, err := json.Marshal(lg)
		if err != nil {
			return err
		}
		topics, err := json.Marshal(lg.Topics)
		if err != nil {
			return err
		}
		topic0 := ""
		if len(lg.Topics) > 0 {
			topic0 = lg.Topics[0]
		}
		_, err = tx.Exec(ctx, `
INSERT INTO event_logs(tx_hash, log_index, block_number, block_hash, address, topic0, topics, data, removed, raw)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
ON CONFLICT(tx_hash, log_index) DO UPDATE
SET block_number=EXCLUDED.block_number, block_hash=EXCLUDED.block_hash, address=EXCLUDED.address,
    topic0=EXCLUDED.topic0, topics=EXCLUDED.topics, data=EXCLUDED.data, removed=EXCLUDED.removed, raw=EXCLUDED.raw
`, lg.TxHash, int64(lg.LogIndex), int64(lg.BlockNumber), lg.BlockHash, lg.Address, topic0, topics, lg.Data, lg.Removed, raw)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (s *PostgresStore) GetBlockMeta(ctx context.Context, number uint64) (model.BlockMeta, bool, error) {
	var (
		n int64
		m model.BlockMeta
	)
	err := s.pool.QueryRow(ctx, `SELECT number, hash, parent_hash FROM blocks WHERE number = $1`, int64(number)).
		Scan(&n, &m.Hash, &m.ParentHash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.BlockMeta{}, false, nil
		}
		return model.BlockMeta{}, false, err
	}
	m.Number = uint64(n)
	return m, true, nil
}

func (s *PostgresStore) GetBlock(ctx context.Context, number uint64) (model.Block, bool, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT data FROM blocks WHERE number = $1`, int64(number)).Scan(&raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.Block{}, false, nil
		}
		return model.Block{}, false, err
	}
	var out model.Block
	if err := json.Unmarshal(raw, &out); err != nil {
		return model.Block{}, false, err
	}
	return out, true, nil
}

func (s *PostgresStore) GetTransaction(ctx context.Context, hash string) (model.Transaction, bool, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT data FROM transactions WHERE hash = $1`, hash).Scan(&raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.Transaction{}, false, nil
		}
		return model.Transaction{}, false, err
	}
	var out model.Transaction
	if err := json.Unmarshal(raw, &out); err != nil {
		return model.Transaction{}, false, err
	}
	return out, true, nil
}

func (s *PostgresStore) QueryEvents(ctx context.Context, f EventFilter) ([]model.EventLog, error) {
	if f.Limit <= 0 {
		f.Limit = 100
	}
	rows, err := s.pool.Query(ctx, `
SELECT raw
FROM event_logs
WHERE address = $1
  AND ($2 = '' OR topic0 = $2)
  AND ($3 = 0 OR block_number >= $3)
  AND ($4 = 0 OR block_number <= $4)
ORDER BY block_number, log_index
LIMIT $5
`, f.Address, f.Topic0, int64(f.From), int64(f.To), f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.EventLog, 0, f.Limit)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var lg model.EventLog
		if err := json.Unmarshal(raw, &lg); err != nil {
			return nil, err
		}
		out = append(out, lg)
	}
	return out, rows.Err()
}

func (s *PostgresStore) LatestIndexed(ctx context.Context) (uint64, error) {
	var latest int64
	err := s.pool.QueryRow(ctx, `SELECT latest_indexed FROM checkpoints WHERE id = 1`).Scan(&latest)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	if latest < 0 {
		return 0, nil
	}
	return uint64(latest), nil
}

func (s *PostgresStore) SetLatestIndexed(ctx context.Context, number uint64) error {
	_, err := s.pool.Exec(ctx, `
INSERT INTO checkpoints(id, latest_indexed)
VALUES(1, $1)
ON CONFLICT(id) DO UPDATE SET latest_indexed = EXCLUDED.latest_indexed
`, int64(number))
	return err
}

func (s *PostgresStore) RollbackFrom(ctx context.Context, number uint64) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `DELETE FROM event_logs WHERE block_number >= $1`, int64(number))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM transactions WHERE block_number >= $1`, int64(number))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM blocks WHERE number >= $1`, int64(number))
	if err != nil {
		return err
	}

	var latest sql.NullInt64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(number), 0) FROM blocks`).Scan(&latest); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO checkpoints(id, latest_indexed)
VALUES(1, $1)
ON CONFLICT(id) DO UPDATE SET latest_indexed = EXCLUDED.latest_indexed
`, latest.Int64); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *PostgresStore) CheckAndStoreIdempotency(ctx context.Context, key string, payloadHash string, response []byte) (bool, []byte, error) {
	if key == "" {
		return false, nil, nil
	}
	var existingHash string
	var existingResp []byte
	err := s.pool.QueryRow(ctx, `SELECT payload_hash, response FROM idempotency_records WHERE k = $1`, key).
		Scan(&existingHash, &existingResp)
	if err == nil {
		if existingHash != payloadHash {
			return false, nil, errors.New("idempotency key reused with different payload")
		}
		return true, existingResp, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, nil, err
	}

	tag, err := s.pool.Exec(ctx, `
INSERT INTO idempotency_records(k, payload_hash, response)
VALUES($1, $2, $3)
ON CONFLICT DO NOTHING
`, key, payloadHash, response)
	if err != nil {
		return false, nil, err
	}

	err = s.pool.QueryRow(ctx, `SELECT payload_hash, response FROM idempotency_records WHERE k = $1`, key).
		Scan(&existingHash, &existingResp)
	if err != nil {
		return false, nil, err
	}
	if existingHash != payloadHash {
		return false, nil, errors.New("idempotency key reused with different payload")
	}
	return tag.RowsAffected() == 0, existingResp, nil
}
