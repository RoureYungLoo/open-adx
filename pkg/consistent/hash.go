// Package consistent implements a consistent hash ring for request routing.
// Uses virtual nodes to ensure even distribution across Bidder nodes.
package consistent

import (
	"fmt"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
)

const defaultVirtualNodes = 150

// Ring is a consistent hash ring.
type Ring struct {
	mu           sync.RWMutex
	ring         map[uint64]string // hash → node name
	sortedHashes []uint64
	nodes        map[string]struct{}
	virtualNodes int
}

// New creates a new consistent hash ring.
func New(virtualNodes int) *Ring {
	if virtualNodes <= 0 {
		virtualNodes = defaultVirtualNodes
	}
	return &Ring{
		ring:         make(map[uint64]string),
		nodes:        make(map[string]struct{}),
		virtualNodes: virtualNodes,
	}
}

// AddNode adds a node to the ring.
func (r *Ring) AddNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[node]; exists {
		return
	}
	r.nodes[node] = struct{}{}

	for i := 0; i < r.virtualNodes; i++ {
		hash := xxhash.Sum64String(fmt.Sprintf("%s#%d", node, i))
		r.ring[hash] = node
		r.sortedHashes = append(r.sortedHashes, hash)
	}
	sort.Slice(r.sortedHashes, func(i, j int) bool {
		return r.sortedHashes[i] < r.sortedHashes[j]
	})
}

// RemoveNode removes a node from the ring.
func (r *Ring) RemoveNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[node]; !exists {
		return
	}
	delete(r.nodes, node)

	for i := 0; i < r.virtualNodes; i++ {
		hash := xxhash.Sum64String(fmt.Sprintf("%s#%d", node, i))
		delete(r.ring, hash)
	}

	// Rebuild sorted hashes without the removed node's virtual nodes.
	newHashes := make([]uint64, 0, len(r.sortedHashes)-r.virtualNodes)
	for _, h := range r.sortedHashes {
		if _, exists := r.ring[h]; exists {
			newHashes = append(newHashes, h)
		}
	}
	r.sortedHashes = newHashes
}

// Get returns the node responsible for the given key.
// Uses binary search on the sorted hash ring for O(log N) lookup.
func (r *Ring) Get(key string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.sortedHashes) == 0 {
		return "", false
	}

	hash := xxhash.Sum64String(key)
	idx := sort.Search(len(r.sortedHashes), func(i int) bool {
		return r.sortedHashes[i] >= hash
	})

	// Wrap around to the first node if we've passed the last hash.
	if idx == len(r.sortedHashes) {
		idx = 0
	}

	return r.ring[r.sortedHashes[idx]], true
}

// GetN returns the N closest nodes for replication purposes.
func (r *Ring) GetN(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.nodes) == 0 {
		return nil
	}

	if n > len(r.nodes) {
		n = len(r.nodes)
	}

	hash := xxhash.Sum64String(key)
	idx := sort.Search(len(r.sortedHashes), func(i int) bool {
		return r.sortedHashes[i] >= hash
	})
	if idx == len(r.sortedHashes) {
		idx = 0
	}

	seen := make(map[string]struct{})
	result := make([]string, 0, n)

	for len(result) < n {
		node := r.ring[r.sortedHashes[idx%len(r.sortedHashes)]]
		if _, alreadySeen := seen[node]; !alreadySeen {
			seen[node] = struct{}{}
			result = append(result, node)
		}
		idx++
	}
	return result
}

// Nodes returns all nodes currently in the ring.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]string, 0, len(r.nodes))
	for n := range r.nodes {
		nodes = append(nodes, n)
	}
	return nodes
}
