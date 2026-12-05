package process

import (
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"time"
)

// selectFiles applies the Include/Exclude globs and the MinAge check to a
// source listing. Directories are ignored. Files that are filtered out or too
// new are not part of the run (Result.Files); the number skipped for being too
// new or unreadable is returned so the run can report it.
func (p *Pipeline) selectFiles(entries []fs.DirEntry, log *slog.Logger) (names []string, tooNew int, err error) {
	names = make([]string, 0, len(entries))
	now := time.Now()
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		ok, err := selected(name, p.Include, p.Exclude)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			continue
		}
		if p.MinAge > 0 {
			info, err := e.Info()
			if err != nil {
				log.Warn("skipping file: cannot stat for minAge check", "file", name, "err", err)
				tooNew++
				continue
			}
			if now.Sub(info.ModTime()) < p.MinAge {
				tooNew++
				continue
			}
		}
		names = append(names, name)
	}
	return names, tooNew, nil
}

// selected reports whether name passes the include/exclude globs: it must
// match an include pattern (or include must be empty) and no exclude pattern.
func selected(name string, include, exclude []string) (bool, error) {
	if len(include) > 0 {
		matched := false
		for _, pat := range include {
			m, err := path.Match(pat, name)
			if err != nil {
				return false, fmt.Errorf("include pattern %q: %w", pat, err)
			}
			if m {
				matched = true
				break
			}
		}
		if !matched {
			return false, nil
		}
	}
	for _, pat := range exclude {
		m, err := path.Match(pat, name)
		if err != nil {
			return false, fmt.Errorf("exclude pattern %q: %w", pat, err)
		}
		if m {
			return false, nil
		}
	}
	return true, nil
}
