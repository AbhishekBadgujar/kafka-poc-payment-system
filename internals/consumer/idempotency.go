package consumer

import "sync"

// ProcessedStore is an in-memory idempotency layer.
// In a real system this would be a database table with a UNIQUE
// constraint on payment_id, or a Redis SET with TTL. The interface
// is the same: "have I seen this ID before?"
type ProcessedStore struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func NewProcessedStore() *ProcessedStore {
	return &ProcessedStore{seen: make(map[string]struct{})}
}

// MarkIfNew returns true if this is the first time the ID was seen,
// false if it's a duplicate. Check + insert is atomic under the mutex,
// matching how a real DB INSERT ... ON CONFLICT DO NOTHING would behave.
func (p *ProcessedStore) MarkIfNew(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.seen[id]; ok {
		return false
	}
	p.seen[id] = struct{}{}
	return true
}
