package source

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
)

// Dir is a local directory source: it reads like os.DirFS(root) and can also
// move and remove files under root, which the pipeline uses for post-commit
// archiving and for claiming files. Every name and directory is a
// slash-separated path relative to root; absolute paths and ".." are rejected.
type Dir struct {
	root string
	fsys fs.FS
}

// NewDir returns a Dir rooted at root.
func NewDir(root string) *Dir { return &Dir{root: root, fsys: os.DirFS(root)} }

// Open implements fs.FS.
func (d *Dir) Open(name string) (fs.File, error) { return d.fsys.Open(name) }

// ReadDir implements fs.ReadDirFS, as os.DirFS does.
func (d *Dir) ReadDir(name string) ([]fs.DirEntry, error) { return fs.ReadDir(d.fsys, name) }

// ReadFile implements fs.ReadFileFS, as os.DirFS does.
func (d *Dir) ReadFile(name string) ([]byte, error) { return fs.ReadFile(d.fsys, name) }

// Stat implements fs.StatFS, as os.DirFS does.
func (d *Dir) Stat(name string) (fs.FileInfo, error) { return fs.Stat(d.fsys, name) }

// local converts a validated slash path into a filesystem path under root.
func (d *Dir) local(op, name string) (string, error) {
	if !fs.ValidPath(name) || name == "." {
		return "", &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	}
	return filepath.Join(d.root, filepath.FromSlash(name)), nil
}

// Move renames the file name into directory dir (created if missing), keeping
// its base name. It refuses to overwrite an existing file, and a missing source
// reports an error matching fs.ErrNotExist (another instance may have taken it).
func (d *Dir) Move(name, dir string) error {
	src, err := d.local("move", name)
	if err != nil {
		return err
	}
	dstDir, err := d.local("move", dir)
	if err != nil {
		return err
	}
	dst := filepath.Join(dstDir, path.Base(name))
	if _, err := os.Lstat(src); err != nil {
		return err
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	if _, err := os.Lstat(dst); err == nil {
		// If the source vanished meanwhile, another instance just moved it
		// there: that is a lost race (fs.ErrNotExist), not a name clash.
		if _, serr := os.Lstat(src); serr != nil {
			return serr
		}
		return fmt.Errorf("move %s: destination %s/%s already exists", name, dir, path.Base(name))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(src, dst)
}

// Remove deletes the file name.
func (d *Dir) Remove(name string) error {
	p, err := d.local("remove", name)
	if err != nil {
		return err
	}
	return os.Remove(p)
}
