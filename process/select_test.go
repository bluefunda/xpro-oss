package process

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func selFS(now time.Time) fstest.MapFS {
	xml := []byte("<Root><Account><Number>1</Number></Account></Root>")
	return fstest.MapFS{
		"a.xml":        {Data: xml, ModTime: now.Add(-time.Hour)},
		"b.xml":        {Data: xml, ModTime: now.Add(-time.Hour)},
		"c.xml.part":   {Data: xml, ModTime: now.Add(-time.Hour)},
		"README.md":    {Data: []byte("hi"), ModTime: now.Add(-time.Hour)},
		"fresh.xml":    {Data: xml, ModTime: now},
		"sub/deep.xml": {Data: xml, ModTime: now.Add(-time.Hour)},
	}
}

func runSel(t *testing.T, p *Pipeline) (Result, *fakeTarget) {
	t.Helper()
	tg := &fakeTarget{batchSize: 10}
	p.Mapping, p.Target = compileMapping(t), tg
	res, err := p.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return res, tg
}

func TestSelected(t *testing.T) {
	tests := []struct {
		name             string
		include, exclude []string
		want             bool
	}{
		{"a.xml", nil, nil, true},
		{"a.xml", []string{"*.xml"}, nil, true},
		{"a.txt", []string{"*.xml"}, nil, false},
		{"a.xml", []string{"*.txt", "a.*"}, nil, true},
		{"a.xml.part", []string{"*.xml"}, nil, false},
		{"a.xml", nil, []string{"*.part"}, true},
		{"a.part", nil, []string{"*.part"}, false},
		{"a.xml", []string{"*.xml"}, []string{"a.*"}, false}, // exclude wins
	}
	for _, tc := range tests {
		got, err := selected(tc.name, tc.include, tc.exclude)
		if err != nil || got != tc.want {
			t.Errorf("selected(%q, %v, %v) = %v, %v; want %v", tc.name, tc.include, tc.exclude, got, err, tc.want)
		}
	}
	if _, err := selected("a", []string{"["}, nil); err == nil {
		t.Error("bad include pattern: want error")
	}
	if _, err := selected("a", nil, []string{"["}); err == nil {
		t.Error("bad exclude pattern: want error")
	}
}

func TestPipeline_DefaultsListEveryTopLevelFile(t *testing.T) {
	res, _ := runSel(t, &Pipeline{Source: selFS(time.Now())})
	// a, b, c.xml.part, README, fresh: 5 files; the sub directory is ignored.
	if res.Files != 5 || res.Skipped != 0 {
		t.Errorf("res = %+v, want 5 files and nothing skipped", res)
	}
}

func TestPipeline_IncludeExclude(t *testing.T) {
	res, tg := runSel(t, &Pipeline{Source: selFS(time.Now()), Include: []string{"*.xml"}, Exclude: []string{"fresh.*"}})
	if res.Files != 2 || tg.inserted != 2 || res.Failed != 0 {
		t.Errorf("res = %+v inserted=%d, want only a.xml and b.xml", res, tg.inserted)
	}
}

func TestPipeline_MinAgeSkipsFreshFiles(t *testing.T) {
	res, tg := runSel(t, &Pipeline{Source: selFS(time.Now()), Include: []string{"*.xml"}, MinAge: time.Minute})
	if res.Files != 2 || res.Skipped != 1 || tg.inserted != 2 {
		t.Errorf("res = %+v inserted=%d, want fresh.xml skipped and 2 files run", res, tg.inserted)
	}
	if res.Inserted+res.Failed != res.Files {
		t.Errorf("Inserted+Failed = %d, want Files = %d", res.Inserted+res.Failed, res.Files)
	}
}

func TestPipeline_LimitAppliesAfterFiltering(t *testing.T) {
	// Without filtering, the first file by name is README.md and would use up the limit.
	res, tg := runSel(t, &Pipeline{Source: selFS(time.Now()), Include: []string{"*.xml"}, MinAge: time.Minute, Limit: 1})
	if res.Files != 1 || tg.inserted != 1 || res.Failed != 0 {
		t.Errorf("res = %+v inserted=%d, want exactly one xml file", res, tg.inserted)
	}
}

func TestPipeline_BadPatternFailsTheRun(t *testing.T) {
	tg := &fakeTarget{batchSize: 10}
	_, err := (&Pipeline{Source: selFS(time.Now()), Mapping: compileMapping(t), Target: tg, Include: []string{"["}}).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "include pattern") {
		t.Errorf("err = %v, want an include-pattern error", err)
	}
}
