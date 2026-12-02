package process

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
)

func TestSplitBatches(t *testing.T) {
	sizes := map[string]int64{"a": 40, "b": 40, "c": 40, "d": 5, "big": 500}
	tests := []struct {
		name      string
		in        []string
		batchSize int
		maxBytes  int64
		want      [][]string
	}{
		{"no byte cap behaves like splitInGroups", []string{"a", "b", "c"}, 2, 0, [][]string{{"a", "b"}, {"c"}}},
		{"byte cap closes a batch early", []string{"a", "b", "c"}, 10, 100, [][]string{{"a", "b"}, {"c"}}},
		{"count cap still applies", []string{"a", "b", "c", "d"}, 2, 1000, [][]string{{"a", "b"}, {"c", "d"}}},
		{"single oversize file gets its own batch", []string{"a", "big", "d"}, 10, 100, [][]string{{"a"}, {"big"}, {"d"}}},
		{"empty", nil, 10, 100, nil},
	}
	for _, tc := range tests {
		got := splitBatches(tc.in, tc.batchSize, sizes, tc.maxBytes)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func sizeFS() fstest.MapFS {
	small := "<Root><Account><Number>1</Number></Account></Root>"
	return fstest.MapFS{
		"a.xml":   {Data: []byte(small)},
		"b.xml":   {Data: []byte(small)},
		"big.xml": {Data: []byte("<Root><Account><Number>" + strings.Repeat("9", 4096) + "</Number></Account></Root>")},
	}
}

func TestPipeline_MaxFileSizeFailsOnlyThatFile(t *testing.T) {
	tg := &fakeTarget{batchSize: 10}
	res, err := (&Pipeline{Source: sizeFS(), Mapping: compileMapping(t), Target: tg, MaxFileSize: 1024}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Files != 3 || res.Inserted != 2 || res.Failed != 1 || tg.inserted != 2 {
		t.Fatalf("res = %+v inserted=%d, want 2 inserted / 1 failed of 3", res, tg.inserted)
	}
	if len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "big.xml") || !strings.Contains(res.Errors[0], "maxFileSize 1024") {
		t.Errorf("errors = %v, want a clear big.xml size error", res.Errors)
	}
	if res.Inserted+res.Failed != res.Files {
		t.Errorf("Inserted+Failed = %d, want Files = %d", res.Inserted+res.Failed, res.Files)
	}
}

func TestPipeline_MaxBatchBytesSplitsBatches(t *testing.T) {
	small := "<Root><Account><Number>1</Number></Account></Root>"
	src := fstest.MapFS{}
	for _, n := range []string{"1.xml", "2.xml", "3.xml", "4.xml"} {
		src[n] = &fstest.MapFile{Data: []byte(small)}
	}
	tg := &fakeTarget{batchSize: 100}
	// Each file is len(small) bytes; room for two per batch.
	res, err := (&Pipeline{Source: src, Mapping: compileMapping(t), Target: tg, MaxBatchBytes: int64(2*len(small) + 1)}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Batches != 2 || res.Inserted != 4 {
		t.Errorf("res = %+v, want 2 batches of 2 files", res)
	}
}

func TestPipeline_NoCapsLeaveBehaviourUnchanged(t *testing.T) {
	tg := &fakeTarget{batchSize: 10}
	res, err := (&Pipeline{Source: sizeFS(), Mapping: compileMapping(t), Target: tg}).Run(context.Background())
	if err != nil || res.Files != 3 || res.Inserted != 3 || res.Batches != 1 {
		t.Errorf("res = %+v, err = %v, want all 3 files in one batch", res, err)
	}
}

// The read itself is guarded, in case a file grew after it was listed.
func TestReadFile_EnforcesMaxFileSize(t *testing.T) {
	p := &Pipeline{Source: sizeFS(), MaxFileSize: 1024}
	if _, err := p.readFile("big.xml"); err == nil || !strings.Contains(err.Error(), "maxFileSize") {
		t.Errorf("err = %v, want a size error", err)
	}
	if raw, err := p.readFile("a.xml"); err != nil || len(raw) == 0 {
		t.Errorf("small file: %v, %d bytes", err, len(raw))
	}
}
