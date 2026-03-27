package consistent

import (
	"fmt"
	"testing"
)

func TestBasicRouting(t *testing.T) {
	ring := New(150)
	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	// Every key should route to a node.
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("user-%d", i)
		node, ok := ring.Get(key)
		if !ok {
			t.Errorf("key %s should route to a node", key)
		}
		if node == "" {
			t.Errorf("expected non-empty node for key %s", key)
		}
	}
}

func TestConsistency(t *testing.T) {
	ring := New(150)
	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	key := "stable-key-abc"
	node1, _ := ring.Get(key)
	node2, _ := ring.Get(key)

	if node1 != node2 {
		t.Errorf("same key should always route to same node: %s != %s", node1, node2)
	}
}

func TestNodeRemoval(t *testing.T) {
	ring := New(150)
	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	// Record which node each key routes to before removal.
	keys := make([]string, 300)
	before := make(map[string]string)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
		node, _ := ring.Get(keys[i])
		before[keys[i]] = node
	}

	ring.RemoveNode("node-3")

	// Keys that were on node-3 should be remapped; others should be stable.
	remapped := 0
	stable := 0
	for _, key := range keys {
		nodeAfter, _ := ring.Get(key)
		if before[key] == "node-3" {
			// These must have moved to a different node.
			if nodeAfter == "node-3" {
				t.Errorf("key %s still routes to removed node-3", key)
			}
			remapped++
		} else if nodeAfter != before[key] {
			// Keys not on node-3 should be unaffected (consistent hashing property).
			t.Errorf("key %s moved from %s to %s unexpectedly", key, before[key], nodeAfter)
		} else {
			stable++
		}
	}
	t.Logf("remapped: %d, stable: %d", remapped, stable)
}

func TestDistribution(t *testing.T) {
	ring := New(150)
	nodes := []string{"node-1", "node-2", "node-3", "node-4", "node-5"}
	for _, n := range nodes {
		ring.AddNode(n)
	}

	counts := make(map[string]int)
	total := 10_000
	for i := 0; i < total; i++ {
		node, _ := ring.Get(fmt.Sprintf("key-%d", i))
		counts[node]++
	}

	// Each node should handle between 10% and 30% of keys (rough balance check).
	for _, n := range nodes {
		pct := float64(counts[n]) / float64(total) * 100
		t.Logf("node %s: %.1f%%", n, pct)
		if pct < 10 || pct > 30 {
			t.Errorf("node %s has %.1f%% of keys, expected 10-30%%", n, pct)
		}
	}
}

func TestEmptyRing(t *testing.T) {
	ring := New(150)
	_, ok := ring.Get("any-key")
	if ok {
		t.Error("empty ring should return ok=false")
	}
}

func BenchmarkGet(b *testing.B) {
	ring := New(150)
	for i := 0; i < 10; i++ {
		ring.AddNode(fmt.Sprintf("node-%d", i))
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ring.Get(fmt.Sprintf("user-%d", i))
			i++
		}
	})
}
