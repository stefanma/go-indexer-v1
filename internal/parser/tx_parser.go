package parser

import (
	"fmt"

	"go-indexer-v1/internal/chain"
	"go-indexer-v1/internal/model"
)

func ParseTransactions(block *chain.Block, receipts map[string]*chain.Receipt) ([]model.Transaction, error) {
	out := make([]model.Transaction, 0, len(block.Transactions))
	for _, tx := range block.Transactions {
		nonce, err := chain.HexToUint64(tx.Nonce)
		if err != nil {
			return nil, fmt.Errorf("parse tx nonce tx=%s: %w", tx.Hash, err)
		}
		gas, err := chain.HexToUint64(tx.Gas)
		if err != nil {
			return nil, fmt.Errorf("parse tx gas tx=%s: %w", tx.Hash, err)
		}
		blockNum, err := chain.HexToUint64(block.Number)
		if err != nil {
			return nil, fmt.Errorf("parse block number: %w", err)
		}
		status := uint64(0)
		if receipt, ok := receipts[tx.Hash]; ok {
			status, err = chain.HexToUint64(receipt.Status)
			if err != nil {
				return nil, fmt.Errorf("parse receipt status tx=%s: %w", tx.Hash, err)
			}
		}
		out = append(out, model.Transaction{
			Hash:        tx.Hash,
			BlockNumber: blockNum,
			BlockHash:   block.Hash,
			From:        tx.From,
			To:          tx.To,
			Value:       tx.Value,
			Nonce:       nonce,
			Gas:         gas,
			GasPrice:    tx.GasPrice,
			Status:      status,
		})
	}
	return out, nil
}
