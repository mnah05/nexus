package internal

import "maps"

import "sync"

// Store is a concurrency-safe in-memory key-value map.
type Store[V any] struct {
	mu sync.RWMutex
	m  map[string]V
}

// NewStore creates an empty in-memory Store.
func NewStore[V any]() *Store[V] {
	return &Store[V]{
		m: make(map[string]V),
	}
}

// Get returns the value for key and whether it was present.
func (s *Store[V]) Get(key string) (V, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

// Set inserts or updates key with val.
func (s *Store[V]) Set(key string, val V) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[key] = val
}

// Del removes key from the store if present.
func (s *Store[V]) Del(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, key)
}

// Snapshot returns a copy of the whole map, safe to read after release.
func (s *Store[V]) Snapshot() map[string]V {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]V, len(s.m))
	maps.Copy(out, s.m)
	return out
}

// Len returns the number of keys currently stored.
func (s *Store[V]) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.m)
}
