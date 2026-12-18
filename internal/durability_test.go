package internal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWALCompactionAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := uint64(1); i <= 3; i++ {
		if err := w.AppendAt(i, OpSet, 1, "x", "a,\r\nb"); err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range []uint64{3, 5} {
		if err := w.AppendAt(i, OpDel, 1, "x", ""); err == nil {
			t.Fatal("accepted invalid index", i)
		}
	}
	if err := w.TruncateBefore(2); err != nil {
		t.Fatal(err)
	}
	if err := w.AppendAt(4, OpDel, 1, "x", ""); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	entries, err := recovered.ReadAll()
	if err != nil || len(entries) != 2 || entries[0].Idx != 3 || entries[0].Val != "a,\r\nb" || entries[1].Idx != 4 {
		t.Fatal(entries, err)
	}
}

func TestReplacementFailurePreservesOriginal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("injected failure")
	_, err := replaceFile(path, func(f *os.File) error {
		if _, err := f.WriteString("partial"); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatal(string(data), err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
}

func TestRecoveryRejectsTornAndMissingRecords(t *testing.T) {
	for _, data := range []string{"1,SET,1,x,partial", "2,SET,1,x,missing-first\n", "1,SET,1,x,a\n3,SET,1,x,b\n"} {
		path := filepath.Join(t.TempDir(), "store.wal")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if kv, err := NewKV(path); err == nil {
			kv.Close()
			t.Fatal("accepted damaged WAL")
		}
	}
}

func TestExclusiveWALAcrossSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	first, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	for i := 0; i < 2; i++ {
		if other, err := NewKV(path); err == nil {
			other.Close()
			t.Fatal("allowed two writers")
		}
		if err := first.ApplyRaft("SET", uint64(i+1), 1, "x", "value"); err != nil {
			t.Fatal(err)
		}
		if err := first.Snapshot(); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{path, path + ".snap"} {
			info, err := os.Stat(name)
			if err != nil || info.Mode().Perm()&0077 != 0 {
				t.Fatal("expected private data file", name, err)
			}
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if v, ok := second.Get("x"); !ok || v != "value" {
		t.Fatal("lost value")
	}
}
