package chain

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

type HeadSubscriber struct {
	wsURL string
}

func NewHeadSubscriber(wsURL string) *HeadSubscriber {
	return &HeadSubscriber{wsURL: wsURL}
}

type wsSubscribeReq struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type wsResp struct {
	Error *rpcError `json:"error"`
}

type wsHeadEvent struct {
	Method string `json:"method"`
	Params struct {
		Result struct {
			Number string `json:"number"`
		} `json:"result"`
	} `json:"params"`
}

func (s *HeadSubscriber) Run(ctx context.Context, onNewHead func(ctx context.Context, number uint64) error) error {
	if s.wsURL == "" {
		return nil
	}

	backoff := time.Second
	for {
		err := s.runOnce(ctx, onNewHead)
		if err == nil || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
		}
	}
}

func (s *HeadSubscriber) runOnce(ctx context.Context, onNewHead func(ctx context.Context, number uint64) error) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, s.wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial ws: %w", err)
	}
	defer conn.Close()

	if err := conn.WriteJSON(wsSubscribeReq{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "eth_subscribe",
		Params:  []any{"newHeads"},
	}); err != nil {
		return fmt.Errorf("subscribe newHeads: %w", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
	_, ack, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("read subscribe ack: %w", err)
	}
	var base wsResp
	if err := json.Unmarshal(ack, &base); err == nil && base.Error != nil {
		return fmt.Errorf("ws subscribe error code=%d msg=%s", base.Error.Code, base.Error.Message)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read ws head message: %w", err)
		}

		var event wsHeadEvent
		if err := json.Unmarshal(msg, &event); err != nil {
			continue
		}
		if event.Method != "eth_subscription" || event.Params.Result.Number == "" {
			continue
		}
		number, err := HexToUint64(event.Params.Result.Number)
		if err != nil {
			continue
		}
		if err := onNewHead(ctx, number); err != nil {
			return err
		}
	}
}
