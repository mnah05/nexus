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

func TestWALSpecialBytesRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	vals := []string{
		"a\r\r\nb",
		"bare\rcr",
		"line1\nline2",
		`comma,and"quote"`,
		"mixed,\r\n\r\r\n\r\n\"end\"",
	}
	for i, v := range vals {
		if err := w.AppendAt(uint64(i+1), OpSet, 1, "k", v); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.TruncateBefore(1); err != nil {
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
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(vals)-1 {
		t.Fatalf("got %d entries, want %d", len(entries), len(vals)-1)
	}
	for i, e := range entries {
		want := vals[i+1]
		if e.Idx != uint64(i+2) || e.Val != want {
			t.Fatalf("entry %d: got (%d, %q), want (%d, %q)", i, e.Idx, e.Val, i+2, want)
		}
	}
}

func TestExportLegacyCRLFRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.wal")
	data := "1,SET,0,plain,val\r\n" +
		"\r\n" +
		"2,SET,0,quoted,\"line1\r\nline2\"\"end\"\r\n" +
		"3,SET,0,emptyquote,\"\"\r\n" +
		"\r\n" +
		"4,SET,0,crlf,\"a\r\nb\"\r\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacy(path)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"plain":      "val",
		"quoted":     "line1\r\nline2\"end",
		"emptyquote": "",
		"crlf":       "a\r\nb",
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, wv := range want {
		if got[k] != wv {
			t.Fatalf("key %q: got %q, want %q", k, got[k], wv)
		}
	}
}

func TestExportLegacyRejectsInvalidEntries(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"del with non-empty val", "1,SET,0,k,v\n2,DEL,0,k,extra\n"},
		{"set with empty key", "1,SET,0,,v\n"},
		{"set with empty key masked by del", "1,SET,0,,v\n2,DEL,0,,\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.wal")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := ExportLegacy(path); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
