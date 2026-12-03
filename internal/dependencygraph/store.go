package dependencygraph

import (
	"maps"
	"sync"
)

type Store struct {
	mu                sync.RWMutex
	graphsByNamespace map[string]*Graph
}

func NewStore(
	graphsByNamespace map[string]*Graph,
) *Store {
	return &Store{
		graphsByNamespace: graphsByNamespace,
	}
}

func (s *Store) Get(
	namespace string,
) (*Graph, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	graph, exists := s.graphsByNamespace[namespace]

	return graph, exists
}

func (s *Store) Snapshot() map[string]*Graph {
	s.mu.RLock()
	defer s.mu.RUnlock()

	graphsByNamespace := make(
		map[string]*Graph,
		len(s.graphsByNamespace),
	)

	maps.Copy(graphsByNamespace, s.graphsByNamespace)

	return graphsByNamespace
}

func (s *Store) Replace(
	graphsByNamespace map[string]*Graph,
) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.graphsByNamespace = graphsByNamespace
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.graphsByNamespace)
}
