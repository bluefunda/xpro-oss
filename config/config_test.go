package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoad_ExpandsEnvAndParses(t *testing.T) {
	t.Setenv("XPRO_TEST_PW", "s3cret")
	p := writeConfig(t, `
source:
  type: sftp
  path: /in
  sftp:
    host: sftp.example
    password: "${XPRO_TEST_PW}"
target:
  db: hana
  table: records
  batchSize: 42
  host: hana.example
  port: 443
  user: u
  password: "${XPRO_TEST_PW}"
  database: TENANT
  sslmode: skip-verify
workers: 3
mapping:
  - column: a
    xpath: /Root/A
  - column: run
    const: "${XPRO_TEST_UNSET}"
`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source.Type != "sftp" || cfg.Source.SFTP.Password != "s3cret" || cfg.Source.SFTP.Host != "sftp.example" {
		t.Errorf("source = %+v", cfg.Source)
	}
	tg := cfg.Target
	if tg.DB != "hana" || tg.BatchSize != 42 || tg.Port != 443 || tg.Password != "s3cret" || tg.Database != "TENANT" || tg.SSLMode != "skip-verify" {
		t.Errorf("target = %+v", tg)
	}
	if cfg.Workers != 3 || len(cfg.Mapping) != 2 {
		t.Errorf("workers=%d mapping=%v", cfg.Workers, cfg.Mapping)
	}
	if c := cfg.Mapping[1].Const; c == nil || *c != "" {
		t.Errorf("unset var should expand to an explicit empty const, got %v", c)
	}
	if cfg.Mapping[0].Const != nil {
		t.Error("a mapping without const must leave Const nil")
	}
}

func TestLoad_Defaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, "mapping: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source.Type != "local" || cfg.Target.DB != "postgres" || cfg.Workers != 8 {
		t.Errorf("defaults not applied: %+v", cfg)
	}
}

func TestLoad_DefaultPathAndErrors(t *testing.T) {
	t.Chdir(t.TempDir())
	if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "read config.yaml") {
		t.Errorf("missing default file: err = %v", err)
	}
	if _, err := Load(writeConfig(t, "source: [unclosed")); err == nil || !strings.Contains(err.Error(), "parse") {
		t.Errorf("bad yaml: err = %v", err)
	}
}

func TestExpandEnv(t *testing.T) {
	t.Setenv("XPRO_A", "1")
	got := expandEnv("${XPRO_A}-${XPRO_NOPE}-$XPRO_A-${1bad}")
	if got != "1--$XPRO_A-${1bad}" {
		t.Errorf("expandEnv = %q", got)
	}
}

// TestLoad_EnvValueCannotInjectYAML: expansion happens after parsing, so a
// value full of YAML metacharacters stays one opaque string.
func TestLoad_EnvValueCannotInjectYAML(t *testing.T) {
	const nasty = "p\"w: x\n  workers: 99 # \\"
	t.Setenv("XPRO_PW", nasty)
	cfg, err := Load(writeConfig(t, "target:\n  password: \"${XPRO_PW}\"\nworkers: 2\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Target.Password != nasty || cfg.Workers != 2 {
		t.Errorf("password=%q workers=%d", cfg.Target.Password, cfg.Workers)
	}
}

func TestLoad_RejectsUnknownKeys(t *testing.T) {
	for name, body := range map[string]string{
		"top level":    "wrokers: 3\n",
		"mapping typo": "mapping:\n  - column: a\n    xpth: /A\n",
		"nested":       "target:\n  hots: x\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, body)); err == nil || !strings.Contains(err.Error(), "parse") {
				t.Errorf("err = %v, want a parse error for the unknown key", err)
			}
		})
	}
}

func TestLoad_EmptyFile(t *testing.T) {
	cfg, err := Load(writeConfig(t, ""))
	if err != nil || cfg.Workers != 8 {
		t.Errorf("cfg=%+v err=%v", cfg, err)
	}
}

func TestLoad_KnownHostsAndExplicitEmptyConst(t *testing.T) {
	cfg, err := Load(writeConfig(t, "source:\n  sftp:\n    knownHosts: /etc/ssh/known_hosts\nmapping:\n  - column: c\n    const: \"\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source.SFTP.KnownHosts != "/etc/ssh/known_hosts" {
		t.Errorf("knownHosts = %q", cfg.Source.SFTP.KnownHosts)
	}
	if c := cfg.Mapping[0].Const; c == nil || *c != "" {
		t.Errorf("explicit empty const must be preserved, got %v", c)
	}
}

// TestRepoConfigsLoad guards the shipped example configs against the strict
// (unknown-key-rejecting) loader.
func TestRepoConfigsLoad(t *testing.T) {
	paths, _ := filepath.Glob("../config.yaml")
	more, _ := filepath.Glob("../examples/*/config.yaml")
	for _, p := range append(paths, more...) {
		if _, err := Load(p); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}
}

func TestLoad_SkipDuplicates(t *testing.T) {
	cfg, err := Load(writeConfig(t, "target:\n  skipDuplicates: true\n"))
	if err != nil || !cfg.Target.SkipDuplicates {
		t.Fatalf("skipDuplicates = %v, err = %v", cfg.Target.SkipDuplicates, err)
	}
	cfg, err = Load(writeConfig(t, "target:\n  db: postgres\n"))
	if err != nil || cfg.Target.SkipDuplicates {
		t.Errorf("default skipDuplicates = %v (%v), want false", cfg.Target.SkipDuplicates, err)
	}
}

func TestLoad_SizeCaps(t *testing.T) {
	cfg, err := Load(writeConfig(t, "maxBatchBytes: 33554432\nsource:\n  maxFileSize: 10485760\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source.MaxFileSize != 10485760 || cfg.MaxBatchBytes != 33554432 {
		t.Errorf("caps = %d / %d", cfg.Source.MaxFileSize, cfg.MaxBatchBytes)
	}
	cfg, err = Load(writeConfig(t, "workers: 2\n"))
	if err != nil || cfg.Source.MaxFileSize != 0 || cfg.MaxBatchBytes != 0 {
		t.Errorf("unset caps = %d / %d (%v), want 0 = unlimited", cfg.Source.MaxFileSize, cfg.MaxBatchBytes, err)
	}
	for _, body := range []string{"maxBatchBytes: -1\n", "source:\n  maxFileSize: -1\n"} {
		if _, err := Load(writeConfig(t, body)); err == nil {
			t.Errorf("%q: want error", body)
		}
	}
}

func TestLoad_SourceSelection(t *testing.T) {
	cfg, err := Load(writeConfig(t, "source:\n  include: [\"*.xml\"]\n  exclude: [\"*.part\", \"tmp_*\"]\n  minAge: 30s\n"))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Source
	if len(s.Include) != 1 || len(s.Exclude) != 2 || s.MinAge != 30*time.Second {
		t.Errorf("source = %+v", s)
	}
	for name, body := range map[string]string{
		"bad include":  "source:\n  include: [\"[\"]\n",
		"bad exclude":  "source:\n  exclude: [\"[\"]\n",
		"negative age": "source:\n  minAge: -1s\n",
	} {
		if _, err := Load(writeConfig(t, body)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestLoad_FileLifecycle(t *testing.T) {
	cfg, err := Load(writeConfig(t, `source:
  onSuccess: {action: move, dir: archive/done}
  onFailure: {action: delete}
  claimDir: claimed
`))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Source
	if s.OnSuccess != (FileAction{Action: "move", Dir: "archive/done"}) || s.OnFailure.Action != "delete" || s.ClaimDir != "claimed" {
		t.Errorf("source = %+v", s)
	}
	// Defaults: nothing configured, nothing happens.
	cfg, err = Load(writeConfig(t, "workers: 2\n"))
	if err != nil || cfg.Source.OnSuccess != (FileAction{}) || cfg.Source.ClaimDir != "" {
		t.Errorf("defaults = %+v (%v)", cfg.Source, err)
	}

	bad := map[string]string{
		"unknown action":      "source:\n  onSuccess: {action: archive}\n",
		"move without dir":    "source:\n  onSuccess: {action: move}\n",
		"absolute dir":        "source:\n  onFailure: {action: move, dir: /tmp/x}\n",
		"dir escapes source":  "source:\n  onSuccess: {action: move, dir: ../out}\n",
		"dot dir":             "source:\n  onSuccess: {action: move, dir: .}\n",
		"claimDir escapes":    "source:\n  claimDir: ../c\n  onSuccess: {action: delete}\n",
		"claimDir no success": "source:\n  claimDir: claimed\n",
		"claimDir none":       "source:\n  claimDir: claimed\n  onSuccess: {action: none}\n",
		"typo in action key":  "source:\n  onSuccess: {actoin: move, dir: a}\n",
	}
	for name, body := range bad {
		if _, err := Load(writeConfig(t, body)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestLoad_RetryAndStatementTimeout(t *testing.T) {
	yml := "target:\n  statementTimeout: 30s\n  retry:\n    attempts: 4\n    delay: 250ms\n    maxDelay: 5s\n    jitter: true\n"
	cfg, err := Load(writeConfig(t, yml))
	if err != nil {
		t.Fatal(err)
	}
	r := cfg.Target.Retry
	if r.Attempts != 4 || r.Delay != 250*time.Millisecond || r.MaxDelay != 5*time.Second || !r.Jitter {
		t.Errorf("retry = %+v", r)
	}
	if cfg.Target.StatementTimeout != 30*time.Second {
		t.Errorf("statementTimeout = %v", cfg.Target.StatementTimeout)
	}

	// Unset keeps the zero value, which the pipeline treats as the defaults.
	cfg, err = Load(writeConfig(t, "target:\n  db: postgres\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Target.Retry != (RetryConfig{}) || cfg.Target.StatementTimeout != 0 {
		t.Errorf("unset retry/timeout = %+v / %v, want zero", cfg.Target.Retry, cfg.Target.StatementTimeout)
	}

	// A typo is still rejected by the strict decoder.
	if _, err := Load(writeConfig(t, "target:\n  retry:\n    attemps: 3\n")); err == nil {
		t.Error("unknown retry key: want error")
	}
}
