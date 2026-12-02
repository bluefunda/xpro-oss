package process

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/bluefunda/xpro-oss/db"
	"github.com/bluefunda/xpro-oss/model"
	"github.com/bluefunda/xpro-oss/source"
)

const goodXML = "<Root><Account><Number>1</Number></Account></Root>"

// outcomeTarget decides each batch's outcome: rows named in reject are
// rejected by the "database" (as *db.RowError), txErr fails the whole
// transaction, and uncertain fails the commit.
type outcomeTarget struct {
	mu        sync.Mutex
	reject    map[string]bool
	txErr     error
	uncertain bool
	inserted  []string
}

func (o *outcomeTarget) DefaultBatchSize() int { return 100 }
func (o *outcomeTarget) InsertBatch(_ context.Context, recs []model.Record) (db.BatchResult, error) {
	if o.uncertain {
		return db.BatchResult{Failed: len(recs)}, fmt.Errorf("commit: %w", db.ErrCommitUncertain)
	}
	if o.txErr != nil {
		return db.BatchResult{Failed: len(recs)}, o.txErr
	}
	var res db.BatchResult
	for _, r := range recs {
		if o.reject[r.SourceName] {
			res.Failed++
			res.Errors = append(res.Errors, &db.RowError{SourceName: r.SourceName, Err: errors.New("constraint violated")})
			continue
		}
		res.Success++
		o.mu.Lock()
		o.inserted = append(o.inserted, r.SourceName)
		o.mu.Unlock()
	}
	return res, nil
}

// lifeDir creates a source directory holding the given files ("bad.xml" is
// unparseable) and returns it with a lister for what is currently in a subdir
// ("" = the top level).
func lifeDir(t *testing.T, files ...string) (*source.Dir, string, func(sub string) []string) {
	t.Helper()
	root := t.TempDir()
	for _, f := range files {
		body := goodXML
		if f == "bad.xml" {
			body = "not xml <<<"
		}
		if err := os.WriteFile(filepath.Join(root, f), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	list := func(sub string) []string {
		entries, err := os.ReadDir(filepath.Join(root, sub))
		if err != nil {
			return nil
		}
		var names []string
		for _, e := range entries {
			if !e.IsDir() {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		return names
	}
	return source.NewDir(root), root, list
}

func eq(got []string, want ...string) bool { return strings.Join(got, ",") == strings.Join(want, ",") }

func TestLifecycle_MoveOnSuccessAndFailure(t *testing.T) {
	src, _, list := lifeDir(t, "ok1.xml", "ok2.xml", "rejected.xml", "bad.xml")
	tg := &outcomeTarget{reject: map[string]bool{"rejected.xml": true}}
	res, err := (&Pipeline{
		Source: src, Mapping: compileMapping(t), Target: tg,
		OnSuccess: Action{Type: "move", Dir: "archive"},
		OnFailure: Action{Type: "move", Dir: "error"},
	}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Files != 4 || res.Inserted != 2 || res.Failed != 2 || res.ActionErrors != 0 {
		t.Fatalf("res = %+v", res)
	}
	if got := list("archive"); !eq(got, "ok1.xml", "ok2.xml") {
		t.Errorf("archive = %v", got)
	}
	// Both the unparseable file and the row the database rejected go to error/.
	if got := list("error"); !eq(got, "bad.xml", "rejected.xml") {
		t.Errorf("error = %v", got)
	}
	if got := list(""); len(got) != 0 {
		t.Errorf("source still holds %v", got)
	}
}

func TestLifecycle_Delete(t *testing.T) {
	src, _, list := lifeDir(t, "ok.xml", "bad.xml")
	res, err := (&Pipeline{Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}, OnSuccess: Action{Type: "delete"}}).Run(context.Background())
	if err != nil || res.Inserted != 1 || res.Failed != 1 {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	// Only the inserted file is deleted; OnFailure is "none", so bad.xml stays.
	if got := list(""); !eq(got, "bad.xml") {
		t.Errorf("source = %v, want only bad.xml left", got)
	}
}

func TestLifecycle_DefaultLeavesFilesAlone(t *testing.T) {
	src, _, list := lifeDir(t, "a.xml", "b.xml")
	res, _ := (&Pipeline{Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}}).Run(context.Background())
	if res.Inserted != 2 || !eq(list(""), "a.xml", "b.xml") {
		t.Errorf("res = %+v, files = %v: default must not touch files", res, list(""))
	}
}

func TestLifecycle_NothingMovedAfterUncertainCommit(t *testing.T) {
	src, _, list := lifeDir(t, "a.xml", "b.xml")
	_, _ = (&Pipeline{
		Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{uncertain: true},
		OnSuccess: Action{Type: "move", Dir: "archive"}, OnFailure: Action{Type: "move", Dir: "error"},
	}).Run(context.Background())
	if !eq(list(""), "a.xml", "b.xml") || len(list("archive")) != 0 || len(list("error")) != 0 {
		t.Errorf("source=%v archive=%v error=%v: an uncertain commit must leave files untouched", list(""), list("archive"), list("error"))
	}
}

func TestLifecycle_WholeTransactionFailureMovesToFailure(t *testing.T) {
	src, _, list := lifeDir(t, "a.xml", "b.xml")
	res, _ := (&Pipeline{
		Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{txErr: errors.New("ORA-00942: table does not exist")},
		OnSuccess: Action{Type: "move", Dir: "archive"}, OnFailure: Action{Type: "move", Dir: "error"},
	}).Run(context.Background())
	if res.Failed != 2 || !eq(list("error"), "a.xml", "b.xml") || len(list("archive")) != 0 {
		t.Errorf("res = %+v error=%v archive=%v", res, list("error"), list("archive"))
	}
}

// A failed move must be logged and counted but must not turn an inserted file
// into a failed one.
func TestLifecycle_ActionFailureDoesNotChangeOutcome(t *testing.T) {
	src, root, list := lifeDir(t, "a.xml", "b.xml")
	// archive/a.xml already exists, so moving a.xml there is refused.
	if err := os.MkdirAll(filepath.Join(root, "archive"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "archive", "a.xml"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := (&Pipeline{Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}, OnSuccess: Action{Type: "move", Dir: "archive"}}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Inserted != 2 || res.Failed != 0 || res.ActionErrors != 1 {
		t.Fatalf("res = %+v, want both inserted, one action error", res)
	}
	if len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "a.xml") {
		t.Errorf("errors = %v", res.Errors)
	}
	if !eq(list(""), "a.xml") || !eq(list("archive"), "a.xml", "b.xml") {
		t.Errorf("source=%v archive=%v", list(""), list("archive"))
	}
	if b, _ := os.ReadFile(filepath.Join(root, "archive", "a.xml")); string(b) != "old" {
		t.Error("an existing archived file was overwritten")
	}
}

func TestLifecycle_ClaimDirMovesThroughClaimThenOn(t *testing.T) {
	src, _, list := lifeDir(t, "a.xml", "b.xml", "bad.xml")
	res, err := (&Pipeline{
		Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{},
		ClaimDir: "claimed", OnSuccess: Action{Type: "move", Dir: "archive"},
	}).Run(context.Background())
	if err != nil || res.Files != 3 || res.Inserted != 2 || res.Failed != 1 {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if !eq(list("archive"), "a.xml", "b.xml") {
		t.Errorf("archive = %v", list("archive"))
	}
	// OnFailure is "none": the unparseable file stays in the claim dir for a look.
	if !eq(list("claimed"), "bad.xml") || len(list("")) != 0 {
		t.Errorf("claimed=%v source=%v", list("claimed"), list(""))
	}
}

// With a claim dir, two pipelines on one source never insert the same file.
func TestLifecycle_ClaimDirPreventsDoubleProcessing(t *testing.T) {
	var files []string
	for i := 0; i < 60; i++ {
		files = append(files, fmt.Sprintf("f%02d.xml", i))
	}
	src, _, list := lifeDir(t, files...)
	tg := &outcomeTarget{}
	mk := func() *Pipeline {
		return &Pipeline{
			Source: src, Mapping: compileMapping(t), Target: tg, BatchSize: 5, Workers: 4,
			ClaimDir: "claimed", OnSuccess: Action{Type: "move", Dir: "archive"},
		}
	}
	var wg sync.WaitGroup
	results := make([]Result, 2)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], _ = mk().Run(context.Background())
		}(i)
	}
	wg.Wait()

	seen := map[string]int{}
	for _, n := range tg.inserted {
		seen[n]++
	}
	for n, c := range seen {
		if c != 1 {
			t.Errorf("%s inserted %d times", n, c)
		}
	}
	if len(seen) != 60 || len(list("archive")) != 60 {
		t.Errorf("inserted %d distinct files, archived %d; want all 60 exactly once", len(seen), len(list("archive")))
	}
	// Files lost to the other pipeline are not part of Files, so the books balance.
	total := 0
	for _, r := range results {
		if r.Inserted+r.Failed != r.Files {
			t.Errorf("Inserted+Failed = %d, want Files = %d", r.Inserted+r.Failed, r.Files)
		}
		total += r.Files
	}
	if total != 60 {
		t.Errorf("Files across both runs = %d, want 60", total)
	}
}

func TestLifecycle_SourceWithoutFileOpsIsRejected(t *testing.T) {
	src := fstest.MapFS{"a.xml": {Data: []byte(goodXML)}}
	for name, p := range map[string]*Pipeline{
		"onSuccess": {OnSuccess: Action{Type: "delete"}},
		"onFailure": {OnFailure: Action{Type: "move", Dir: "e"}},
		"claimDir":  {ClaimDir: "c"},
	} {
		p.Source, p.Mapping, p.Target = src, compileMapping(t), &outcomeTarget{}
		if _, err := p.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "cannot move or delete") {
			t.Errorf("%s: err = %v, want the source-capability error", name, err)
		}
	}
	// Without lifecycle settings, a plain fs.FS is fine.
	if res, err := (&Pipeline{Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}}).Run(context.Background()); err != nil || res.Inserted != 1 {
		t.Errorf("plain fs.FS: res = %+v, err = %v", res, err)
	}
}

// A file refused for its size never reaches a batch, but still gets OnFailure,
// so it is not re-failed on every run.
func TestLifecycle_OversizedFileGetsOnFailure(t *testing.T) {
	src, root, list := lifeDir(t, "ok.xml")
	big := "<Root><Account><Number>" + strings.Repeat("9", 4096) + "</Number></Account></Root>"
	if err := os.WriteFile(filepath.Join(root, "big.xml"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := (&Pipeline{
		Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}, MaxFileSize: 1024,
		OnSuccess: Action{Type: "move", Dir: "archive"}, OnFailure: Action{Type: "move", Dir: "error"},
	}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Files != 2 || res.Inserted != 1 || res.Failed != 1 || res.ActionErrors != 0 {
		t.Fatalf("res = %+v", res)
	}
	if !eq(list("archive"), "ok.xml") || !eq(list("error"), "big.xml") || len(list("")) != 0 {
		t.Errorf("archive=%v error=%v source=%v", list("archive"), list("error"), list(""))
	}
	// A second run finds nothing left to fail.
	res, _ = (&Pipeline{Source: src, Mapping: compileMapping(t), Target: &outcomeTarget{}, MaxFileSize: 1024, OnFailure: Action{Type: "move", Dir: "error"}}).Run(context.Background())
	if res.Files != 0 || res.Failed != 0 {
		t.Errorf("rerun res = %+v, want nothing to process", res)
	}
}
