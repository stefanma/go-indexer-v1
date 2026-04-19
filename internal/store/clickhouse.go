package store

import "context"

// ClickhouseAnalytics keeps extension point for OLAP sink.
// This demo implementation delegates to the same IndexStore.
type ClickhouseAnalytics struct {
	store IndexStore
}

func NewClickhouseAnalytics(store IndexStore) *ClickhouseAnalytics {
	return &ClickhouseAnalytics{store: store}
}

func (c *ClickhouseAnalytics) QueryEvents(ctx context.Context, f EventFilter) error {
	_, err := c.store.QueryEvents(ctx, f)
	return err
}
