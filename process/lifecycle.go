package process

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path"

	"github.com/bluefunda/xpro-oss/db"
)

// Action is what to do with a file once its outcome is known.
type Action struct {
	// Type is "" or "none" (leave the file), "move" or "delete".
	Type string
	// Dir is the destination of a "move", relative to the source root.
	Dir string
}

func (a Action) active() bool { return a.Type == "move" || a.Type == "delete" }

// FileOps is the optional capability a Source needs for the file lifecycle
// (Pipeline.OnSuccess, OnFailure, ClaimDir): rename a file into a directory and
// delete one. source.Dir and source.SFTP implement it. Names are paths relative
// to the source root.
type FileOps interface {
	// Move renames name into dir, keeping its base name, never overwriting. A
	// missing file must report an error matching fs.ErrNotExist.
	Move(name, dir string) error
	Remove(name string) error
}

// lifecycle reports whether any file lifecycle setting is in use.
func (p *Pipeline) lifecycle() bool {
	return p.OnSuccess.active() || p.OnFailure.active() || p.ClaimDir != ""
}

// fileOps returns the source's FileOps, or an error naming what is missing.
// It returns nil, nil when no lifecycle is configured.
func (p *Pipeline) fileOps() (FileOps, error) {
	if !p.lifecycle() {
		return nil, nil
	}
	ops, ok := p.Source.(FileOps)
	if !ok {
		return nil, fmt.Errorf("source %T cannot move or delete files, which onSuccess/onFailure/claimDir need", p.Source)
	}
	return ops, nil
}

// tracked is a file in the middle of a batch: its listed name and where it is
// now (its claimed location when ClaimDir is set).
type tracked struct{ name, loc string }

// batchExtras carries what runBatch reports beyond db.BatchResult.
type batchExtras struct {
	lost       int     // files another instance claimed first: not part of this run
	actionErrs []error // moves/deletes that failed; the file's outcome is unchanged
}

// claim moves name into ClaimDir and returns where it now lives. lost is true
// when the file was already gone, i.e. another instance claimed it first.
func (p *Pipeline) claim(ops FileOps, name string) (loc string, lost bool, err error) {
	if p.ClaimDir == "" {
		return name, false, nil
	}
	if err := ops.Move(name, p.ClaimDir); err != nil {
		return "", errors.Is(err, fs.ErrNotExist), err
	}
	return path.Join(p.ClaimDir, name), false, nil
}

// apply runs the configured action on one file. A failure is logged and
// returned, never turned into a file failure: the data is already committed
// (or already known to have failed).
func apply(ops FileOps, log *slog.Logger, a Action, f tracked, outcome string) error {
	var err error
	switch a.Type {
	case "move":
		err = ops.Move(f.loc, a.Dir)
	case "delete":
		err = ops.Remove(f.loc)
	default:
		return nil
	}
	if err != nil {
		log.Error("after-commit file action failed", "file", f.name, "outcome", outcome, "action", a.Type, "err", err)
		return fmt.Errorf("%s: %s after %s: %w", f.name, a.Type, outcome, err)
	}
	return nil
}

// failedRows returns the source names of rows the database rejected.
func failedRows(res db.BatchResult) map[string]bool {
	failed := make(map[string]bool, len(res.Errors))
	for _, e := range res.Errors {
		var re *db.RowError
		if errors.As(e, &re) {
			failed[re.SourceName] = true
		}
	}
	return failed
}
