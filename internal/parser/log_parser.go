package parser

import (
	"fmt"

	"go-indexer-v1/internal/chain"
	"go-indexer-v1/internal/model"
)

func ParseLogs(block *chain.Block, receipts map[string]*chain.Receipt) ([]model.EventLog, error) {
	blockNum, err := chain.HexToUint64(block.Number)
	if err != nil {
		return nil, fmt.Errorf("parse block number for logs: %w", err)
	}

	logs := make([]model.EventLog, 0, len(block.Transactions)*2)
	for txHash, receipt := range receipts {
		for _, lg := range receipt.Logs {
			logIndex, err := chain.HexToUint64(lg.Index)
			if err != nil {
				return nil, fmt.Errorf("parse log index tx=%s: %w", txHash, err)
			}
			logs = append(logs, model.EventLog{
				BlockNumber: blockNum,
				BlockHash:   block.Hash,
				TxHash:      txHash,
				LogIndex:    logIndex,
				Address:     lg.Address,
				Topics:      append([]string(nil), lg.Topics...),
				Data:        lg.Data,
				Removed:     lg.Removed,
			})
		}
	}
	return logs, nil
}
