package chain

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client interface {
	LatestBlockNumber(ctx context.Context) (uint64, error)
	GetBlockByNumber(ctx context.Context, number uint64) (*Block, error)
	GetTransactionReceipt(ctx context.Context, txHash string) (*Receipt, error)
	GetBlockHashByNumber(ctx context.Context, number uint64) (string, error)
}

type RPCClient struct {
	endpoint   string
	httpClient *http.Client
}

func NewRPCClient(endpoint string, timeout time.Duration) *RPCClient {
	return &RPCClient{
		endpoint: endpoint,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
	ID      int    `json:"id"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type Block struct {
	Number       string            `json:"number"`
	Hash         string            `json:"hash"`
	ParentHash   string            `json:"parentHash"`
	Timestamp    string            `json:"timestamp"`
	Transactions []BlockTxEnvelope `json:"transactions"`
}

type BlockTxEnvelope struct {
	Hash     string `json:"hash"`
	From     string `json:"from"`
	To       string `json:"to"`
	Value    string `json:"value"`
	Nonce    string `json:"nonce"`
	Gas      string `json:"gas"`
	GasPrice string `json:"gasPrice"`
}

type Receipt struct {
	TransactionHash string       `json:"transactionHash"`
	Status          string       `json:"status"`
	Logs            []ReceiptLog `json:"logs"`
}

type ReceiptLog struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
	Removed bool     `json:"removed"`
	Index   string   `json:"logIndex"`
}

func (c *RPCClient) LatestBlockNumber(ctx context.Context) (uint64, error) {
	var result string
	if err := c.call(ctx, "eth_blockNumber", []any{}, &result); err != nil {
		return 0, err
	}
	return hexToUint64(result)
}

func (c *RPCClient) GetBlockByNumber(ctx context.Context, number uint64) (*Block, error) {
	var block *Block
	if err := c.call(ctx, "eth_getBlockByNumber", []any{uint64ToHex(number), true}, &block); err != nil {
		return nil, err
	}
	if block == nil || block.Hash == "" {
		return nil, fmt.Errorf("block %d not found", number)
	}
	return block, nil
}

func (c *RPCClient) GetTransactionReceipt(ctx context.Context, txHash string) (*Receipt, error) {
	var receipt *Receipt
	if err := c.call(ctx, "eth_getTransactionReceipt", []any{txHash}, &receipt); err != nil {
		return nil, err
	}
	if receipt == nil {
		return nil, fmt.Errorf("receipt not found for tx=%s", txHash)
	}
	return receipt, nil
}

func (c *RPCClient) GetBlockHashByNumber(ctx context.Context, number uint64) (string, error) {
	var block *struct {
		Hash string `json:"hash"`
	}
	if err := c.call(ctx, "eth_getBlockByNumber", []any{uint64ToHex(number), false}, &block); err != nil {
		return "", err
	}
	if block == nil || block.Hash == "" {
		return "", fmt.Errorf("block hash not found for number=%d", number)
	}
	return block.Hash, nil
}

func (c *RPCClient) call(ctx context.Context, method string, params []any, result any) error {
	reqBody, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
		ID:      1,
	})
	if err != nil {
		return fmt.Errorf("marshal rpc request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return fmt.Errorf("new rpc request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("rpc call %s: %w", method, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("rpc status=%d body=%s", resp.StatusCode, string(body))
	}

	var out rpcResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return fmt.Errorf("decode rpc response: %w", err)
	}
	if out.Error != nil {
		return fmt.Errorf("rpc error code=%d msg=%s", out.Error.Code, out.Error.Message)
	}
	if result == nil {
		return nil
	}
	if err := json.Unmarshal(out.Result, result); err != nil {
		return fmt.Errorf("unmarshal rpc result (%s): %w", method, err)
	}
	return nil
}

func hexToUint64(raw string) (uint64, error) {
	clean := strings.TrimPrefix(raw, "0x")
	if clean == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(clean, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("parse hex uint64 %q: %w", raw, err)
	}
	return v, nil
}

func hexToBig(raw string) (*big.Int, error) {
	clean := strings.TrimPrefix(raw, "0x")
	if clean == "" {
		return big.NewInt(0), nil
	}
	v, ok := new(big.Int).SetString(clean, 16)
	if !ok {
		return nil, fmt.Errorf("parse hex big %q", raw)
	}
	return v, nil
}

func uint64ToHex(v uint64) string {
	return fmt.Sprintf("0x%x", v)
}

func HexToUint64(raw string) (uint64, error) {
	return hexToUint64(raw)
}

func HexToBig(raw string) (*big.Int, error) {
	return hexToBig(raw)
}
