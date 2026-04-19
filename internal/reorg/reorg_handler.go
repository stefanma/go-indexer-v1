package reorg

import (
	"context"
	"fmt"

	"go-indexer-v1/internal/chain"
	"go-indexer-v1/internal/model"
	"go-indexer-v1/internal/store"
)

type Handler struct {
	chain chain.Client
	store store.IndexStore
}

func NewHandler(chainClient chain.Client, indexStore store.IndexStore) *Handler {
	return &Handler{
		chain: chainClient,
		store: indexStore,
	}
}

func (h *Handler) EnsureCanonical(ctx context.Context, block model.Block) error {
	if block.Number == 0 {
		return nil
	}

	prev, ok, err := h.store.GetBlockMeta(ctx, block.Number-1)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if prev.Hash == block.ParentHash {
		return nil
	}

	ancestor, err := h.findCommonAncestor(ctx, block.Number-1)
	if err != nil {
		return err
	}
	if err := h.store.RollbackFrom(ctx, ancestor+1); err != nil {
		return fmt.Errorf("rollback from %d: %w", ancestor+1, err)
	}
	return h.store.SetLatestIndexed(ctx, ancestor)
}

func (h *Handler) findCommonAncestor(ctx context.Context, from uint64) (uint64, error) {
	for i := int64(from); i >= 0; i-- {
		localMeta, ok, err := h.store.GetBlockMeta(ctx, uint64(i))
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		chainHash, err := h.chain.GetBlockHashByNumber(ctx, uint64(i))
		if err != nil {
			return 0, err
		}
		if chainHash == localMeta.Hash {
			return uint64(i), nil
		}
	}
	return 0, nil
}
