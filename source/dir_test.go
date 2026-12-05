package source

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// fileOps is what both Dir and SFTP offer the pipeline.
type fileOps interface {
	fs.FS
	Move(name, dir string) error
	Remove(name string) error
}

// exerciseFileOps runs the same move/remove contract against any source whose
// files live under root on disk.
func exerciseFileOps(t *testing.T, s fileOps, root string) {
	t.Helper()
	write := func(rel, body string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(rel string) bool {
		_, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
		return err == nil
	}

	write("a.xml", "<a/>")
	if err := s.Move("a.xml", "archive/2026"); err != nil {
		t.Fatalf("Move: %v", err)
	}
	if exists("a.xml") || !exists("archive/2026/a.xml") {
		t.Error("Move should create the directory and relocate the file")
	}

	// A file inside a claim dir keeps its base name when moved on.
	write("claimed/b.xml", "<b/>")
	if err := s.Move("claimed/b.xml", "done"); err != nil || !exists("done/b.xml") || exists("claimed/b.xml") {
		t.Errorf("Move from a subdir: err = %v", err)
	}

	// Never overwrite an existing destination.
	write("a.xml", "<new/>")
	if err := s.Move("a.xml", "archive/2026"); err == nil {
		t.Error("Move onto an existing file: want error")
	}
	if !exists("a.xml") {
		t.Error("a refused Move must leave the source in place")
	}

	// A missing source matches fs.ErrNotExist (a lost claim).
	if err := s.Move("ghost.xml", "claimed"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Move of a missing file = %v, want fs.ErrNotExist", err)
	}

	if err := s.Remove("a.xml"); err != nil || exists("a.xml") {
		t.Errorf("Remove: err = %v", err)
	}
	if err := s.Remove("a.xml"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Remove of a missing file = %v, want fs.ErrNotExist", err)
	}

	// Names and directories must stay inside the root.
	write("x.xml", "<x/>")
	for _, bad := range []struct{ name, dir string }{
		{"../x.xml", "d"}, {"/etc/passwd", "d"}, {"x.xml", "../out"}, {"x.xml", "/tmp"}, {"x.xml", "."}, {".", "d"},
	} {
		if err := s.Move(bad.name, bad.dir); err == nil {
			t.Errorf("Move(%q, %q): want error", bad.name, bad.dir)
		}
	}
	for _, bad := range []string{"../x.xml", "/etc/passwd", "."} {
		if err := s.Remove(bad); err == nil {
			t.Errorf("Remove(%q): want error", bad)
		}
	}
	if !exists("x.xml") {
		t.Error("rejected operations must not touch the file")
	}
}

func TestDir_ReadsLikeDirFS(t *testing.T) {
	root := t.TempDir()
	_ = os.WriteFile(filepath.Join(root, "a.xml"), []byte("<a/>"), 0o600)
	_ = os.Mkdir(filepath.Join(root, "sub"), 0o700)
	d := NewDir(root)
	entries, err := fs.ReadDir(d, ".")
	if err != nil || len(entries) != 2 {
		t.Fatalf("ReadDir = %v, %v", entries, err)
	}
	if b, err := fs.ReadFile(d, "a.xml"); err != nil || string(b) != "<a/>" {
		t.Errorf("ReadFile = %q, %v", b, err)
	}
	if fi, err := fs.Stat(d, "a.xml"); err != nil || fi.Size() != 4 {
		t.Errorf("Stat = %v, %v", fi, err)
	}
}

func TestDir_MoveRemove(t *testing.T) {
	root := t.TempDir()
	exerciseFileOps(t, NewDir(root), root)
}

func TestSFTP_MoveRemove(t *testing.T) {
	root := t.TempDir()
	s := &SFTP{Dest: startSFTPServer(t), Path: root}
	if err := s.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	exerciseFileOps(t, s, root)
}

func TestSFTP_MoveRemoveNotConnected(t *testing.T) {
	s := &SFTP{Path: "/x"}
	if err := s.Move("a", "b"); err == nil {
		t.Error("Move before Connect should fail")
	}
	if err := s.Remove("a"); err == nil {
		t.Error("Remove before Connect should fail")
	}
}
