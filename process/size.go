package process

import (
	"fmt"
	"io"
	"io/fs"
)

// fileSizes returns each regular file's size from the listing, or nil when no
// size cap is configured (so the common case pays nothing). A file whose size
// can't be read is absent from the map and treated as size 0 here; the read
// itself is still guarded by MaxFileSize.
func (p *Pipeline) fileSizes(entries []fs.DirEntry) map[string]int64 {
	if p.MaxFileSize <= 0 && p.MaxBatchBytes <= 0 {
		return nil
	}
	sizes := make(map[string]int64, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if info, err := e.Info(); err == nil {
			sizes[e.Name()] = info.Size()
		}
	}
	return sizes
}

// rejectedFile is a file refused before it was read, with the reason.
type rejectedFile struct {
	name string
	err  error
}

// splitOversized separates files larger than MaxFileSize from names, returning
// the files to process and the rejected ones with their errors.
func (p *Pipeline) splitOversized(names []string, sizes map[string]int64) (kept []string, rejected []rejectedFile) {
	if p.MaxFileSize <= 0 {
		return names, nil
	}
	kept = make([]string, 0, len(names))
	for _, n := range names {
		if sz := sizes[n]; sz > p.MaxFileSize {
			rejected = append(rejected, rejectedFile{name: n, err: fmt.Errorf("%s: size %d bytes exceeds maxFileSize %d", n, sz, p.MaxFileSize)})
			continue
		}
		kept = append(kept, n)
	}
	return kept, rejected
}

// readFile reads one file, refusing to hold more than MaxFileSize bytes in
// memory even if the file grew after it was listed.
func (p *Pipeline) readFile(name string) ([]byte, error) {
	if p.MaxFileSize <= 0 {
		return fs.ReadFile(p.Source, name)
	}
	f, err := p.Source.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, p.MaxFileSize+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > p.MaxFileSize {
		return nil, fmt.Errorf("size exceeds maxFileSize %d", p.MaxFileSize)
	}
	return raw, nil
}

// splitBatches splits names into batches of at most batchSize files. When
// maxBytes > 0 a batch is also closed before its listed sizes would add up past
// maxBytes; a single file larger than maxBytes gets a batch of its own.
func splitBatches(names []string, batchSize int, sizes map[string]int64, maxBytes int64) [][]string {
	if maxBytes <= 0 {
		return splitInGroups(names, batchSize)
	}
	var batches [][]string
	var cur []string
	var curBytes int64
	for _, n := range names {
		sz := sizes[n]
		if len(cur) > 0 && (len(cur) >= batchSize || curBytes+sz > maxBytes) {
			batches = append(batches, cur)
			cur, curBytes = nil, 0
		}
		cur = append(cur, n)
		curBytes += sz
	}
	if len(cur) > 0 {
		batches = append(batches, cur)
	}
	return batches
}
