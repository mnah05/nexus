package internal

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"

	"mnah/nexus/internal/raft"
)

func silenceBenchLogs(b *testing.B) {
	b.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(prev) })
}

func makeBenchKeys(prefix string, count int) []string {
	keys := make([]string, count)
	for i := range count {
		keys[i] = fmt.Sprintf("%s-%06d", prefix, i)
	}
	return keys
}

func seedBenchKV(b *testing.B, count int) (*KV, string, []string) {
	b.Helper()
	silenceBenchLogs(b)
	dbPath := filepath.Join(b.TempDir(), "bench.db")
	keys := makeBenchKeys("key", count)
	entries := make([]raft.Entry, count)
	for i, key := range keys {
		entries[i] = raft.Entry{
			Idx:  uint64(i + 1),
			Term: 1,
			Op:   raft.OpSet,
			Key:  key,
			Val:  "value",
		}
	}
	if err := InstallDatabase(dbPath, entries); err != nil {
		b.Fatal(err)
	}
	kv, err := NewKV(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	return kv, dbPath, keys
}

func BenchmarkKVRead(b *testing.B) {
	kv, _, keys := seedBenchKV(b, 1000)
	defer kv.Close()

	i := 0
	for b.Loop() {
		key := keys[i%len(keys)]
		if _, ok := kv.Get(key); !ok {
			b.Fatalf("missing %s", key)
		}
		i++
	}
}

func BenchmarkKVDurableApply(b *testing.B) {
	silenceBenchLogs(b)
	dbPath := filepath.Join(b.TempDir(), "apply.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	defer kv.Close()

	keys := makeBenchKeys("k", 1000)
	i := 0
	for b.Loop() {
		idx := uint64(i + 1)
		if err := kv.ApplyRaft("SET", idx, 1, keys[i%len(keys)], "value"); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

func BenchmarkKVParallelReads(b *testing.B) {
	kv, _, keys := seedBenchKV(b, 1000)
	defer kv.Close()

	var counter atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := int(counter.Add(1))
		for pb.Next() {
			key := keys[i%len(keys)]
			if _, ok := kv.Get(key); !ok {
				b.Fatalf("missing %s", key)
			}
			i++
		}
	})
}

func BenchmarkKVMixed(b *testing.B) {
	kv, _, keys := seedBenchKV(b, 1000)
	defer kv.Close()

	nextIdx := kv.NextIdx()
	i := 0
	for b.Loop() {
		key := keys[i%len(keys)]
		if i%10 == 0 {
			if err := kv.ApplyRaft("SET", nextIdx, 1, key, "updated"); err != nil {
				b.Fatal(err)
			}
			nextIdx++
		} else {
			if _, ok := kv.Get(key); !ok {
				b.Fatalf("missing %s", key)
			}
		}
		i++
	}
}

func BenchmarkKVList(b *testing.B) {
	kv, _, _ := seedBenchKV(b, 500)
	defer kv.Close()

	for b.Loop() {
		m := kv.List()
		if len(m) != 500 {
			b.Fatalf("len = %d, want 500", len(m))
		}
	}
}

func BenchmarkKVReopen(b *testing.B) {
	kv, dbPath, _ := seedBenchKV(b, 1000)
	if err := kv.Close(); err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		reopened, err := NewKV(dbPath)
		if err != nil {
			b.Fatal(err)
		}
		if err := reopened.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKVSnapshot(b *testing.B) {
	kv, _, _ := seedBenchKV(b, 1000)
	defer kv.Close()

	for b.Loop() {
		if err := kv.Snapshot(); err != nil {
			b.Fatal(err)
		}
	}
}
