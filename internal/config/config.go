package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	ConfigPath      string
	RPCEndpoint     string
	WSRPCURL        string
	StartBlock      uint64
	BatchSize       uint64
	Concurrency     int
	Confirmations   uint64
	PollInterval    time.Duration
	ReceiptParallel int
	StorePath       string
	StoreBackend    string
	PostgresDSN     string
	HTTPAddr        string
	RPCTimeout      time.Duration
	KafkaBrokers    string
	KafkaTopic      string
}

func Load() Config {
	cfg := defaultConfig()
	cfg.ConfigPath = getenv("INDEXER_CONFIG_PATH", cfg.ConfigPath)
	_ = loadYAML(&cfg, cfg.ConfigPath)
	applyEnvOverrides(&cfg)
	return cfg
}

func defaultConfig() Config {
	return Config{
		ConfigPath:      filepath.FromSlash("config/config.yaml"),
		RPCEndpoint:     "https://ethereum-rpc.publicnode.com",
		WSRPCURL:        "",
		StartBlock:      0,
		BatchSize:       100,
		Concurrency:     8,
		Confirmations:   6,
		PollInterval:    3 * time.Second,
		ReceiptParallel: 16,
		StorePath:       "data/indexer_state.json",
		StoreBackend:    "file",
		PostgresDSN:     "",
		HTTPAddr:        ":8080",
		RPCTimeout:      15 * time.Second,
		KafkaBrokers:    "",
		KafkaTopic:      "evm.indexed.blocks",
	}
}

type yamlConfig struct {
	RPCEndpoint     string `yaml:"rpc_endpoint"`
	WSRPCURL        string `yaml:"ws_rpc_url"`
	StartBlock      uint64 `yaml:"start_block"`
	BatchSize       uint64 `yaml:"batch_size"`
	Concurrency     int    `yaml:"concurrency"`
	Confirmations   uint64 `yaml:"confirmations"`
	PollInterval    string `yaml:"poll_interval"`
	ReceiptParallel int    `yaml:"receipt_parallel"`
	StoreBackend    string `yaml:"store_backend"`
	StorePath       string `yaml:"store_path"`
	PostgresDSN     string `yaml:"postgres_dsn"`
	HTTPAddr        string `yaml:"http_addr"`
	RPCTimeout      string `yaml:"rpc_timeout"`
	KafkaBrokers    string `yaml:"kafka_brokers"`
	KafkaTopic      string `yaml:"kafka_topic"`
}

func loadYAML(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read config yaml: %w", err)
	}
	if len(data) == 0 {
		return nil
	}

	var yc yamlConfig
	if err := yaml.Unmarshal(data, &yc); err != nil {
		return fmt.Errorf("unmarshal config yaml: %w", err)
	}

	if yc.RPCEndpoint != "" {
		cfg.RPCEndpoint = yc.RPCEndpoint
	}
	if yc.WSRPCURL != "" {
		cfg.WSRPCURL = yc.WSRPCURL
	}
	if yc.StartBlock > 0 {
		cfg.StartBlock = yc.StartBlock
	}
	if yc.BatchSize > 0 {
		cfg.BatchSize = yc.BatchSize
	}
	if yc.Concurrency > 0 {
		cfg.Concurrency = yc.Concurrency
	}
	if yc.Confirmations > 0 {
		cfg.Confirmations = yc.Confirmations
	}
	if yc.PollInterval != "" {
		if d, err := time.ParseDuration(yc.PollInterval); err == nil {
			cfg.PollInterval = d
		}
	}
	if yc.ReceiptParallel > 0 {
		cfg.ReceiptParallel = yc.ReceiptParallel
	}
	if yc.StoreBackend != "" {
		cfg.StoreBackend = yc.StoreBackend
	}
	if yc.StorePath != "" {
		cfg.StorePath = yc.StorePath
	}
	if yc.PostgresDSN != "" {
		cfg.PostgresDSN = yc.PostgresDSN
	}
	if yc.HTTPAddr != "" {
		cfg.HTTPAddr = yc.HTTPAddr
	}
	if yc.RPCTimeout != "" {
		if d, err := time.ParseDuration(yc.RPCTimeout); err == nil {
			cfg.RPCTimeout = d
		}
	}
	if yc.KafkaBrokers != "" {
		cfg.KafkaBrokers = yc.KafkaBrokers
	}
	if yc.KafkaTopic != "" {
		cfg.KafkaTopic = yc.KafkaTopic
	}
	return nil
}

func applyEnvOverrides(cfg *Config) {
	cfg.ConfigPath = getenv("INDEXER_CONFIG_PATH", cfg.ConfigPath)
	cfg.RPCEndpoint = getenv("INDEXER_RPC_ENDPOINT", cfg.RPCEndpoint)
	cfg.WSRPCURL = getenv("INDEXER_WS_RPC_URL", cfg.WSRPCURL)
	cfg.StartBlock = mustUint64("INDEXER_START_BLOCK", cfg.StartBlock)
	cfg.BatchSize = mustUint64("INDEXER_BATCH_SIZE", cfg.BatchSize)
	cfg.Concurrency = mustInt("INDEXER_CONCURRENCY", cfg.Concurrency)
	cfg.Confirmations = mustUint64("INDEXER_CONFIRMATIONS", cfg.Confirmations)
	cfg.PollInterval = mustDuration("INDEXER_POLL_INTERVAL", cfg.PollInterval)
	cfg.ReceiptParallel = mustInt("INDEXER_RECEIPT_PARALLEL", cfg.ReceiptParallel)
	cfg.StoreBackend = getenv("INDEXER_STORE_BACKEND", cfg.StoreBackend)
	cfg.StorePath = getenv("INDEXER_STORE_PATH", cfg.StorePath)
	cfg.PostgresDSN = getenv("INDEXER_POSTGRES_DSN", cfg.PostgresDSN)
	cfg.HTTPAddr = getenv("INDEXER_HTTP_ADDR", cfg.HTTPAddr)
	cfg.RPCTimeout = mustDuration("INDEXER_RPC_TIMEOUT", cfg.RPCTimeout)
	cfg.KafkaBrokers = getenv("INDEXER_KAFKA_BROKERS", cfg.KafkaBrokers)
	cfg.KafkaTopic = getenv("INDEXER_KAFKA_TOPIC", cfg.KafkaTopic)
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustUint64(key string, fallback uint64) uint64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	out, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return fallback
	}
	return out
}

func mustInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	out, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return out
}

func mustDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	out, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return out
}
