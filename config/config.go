// Package config loads xpro-oss's configuration from config.yaml, with
// ${VAR} environment-variable expansion. It is plain data and does no I/O
// beyond reading the file; SAP BTP binding detection lives in package btp.
// Every field has a non-BTP default so xpro-oss runs unmodified on AWS, GCP,
// or bare metal — BTP is opt-in, never required.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"reflect"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

// AppConfig is the root configuration for xpro-oss.
type AppConfig struct {
	Source  SourceConfig   `yaml:"source"`
	Target  TargetConfig   `yaml:"target"`
	Mapping []MappingField `yaml:"mapping"`

	// Workers bounds how many batches process concurrently. Defaults to 8.
	Workers int `yaml:"workers"`

	// MaxBatchBytes closes a batch early once its files' listed sizes add up
	// past this many bytes (0 = batches are bounded by batchSize only). Peak
	// memory is roughly workers x batch size x file size; this bounds it when
	// file sizes vary.
	MaxBatchBytes int64 `yaml:"maxBatchBytes"`
}

// SourceConfig describes where XML files are read from.
type SourceConfig struct {
	// Type selects the source implementation: "local" (default) or "sftp".
	Type string     `yaml:"type"`
	Path string     `yaml:"path"`
	SFTP SFTPConfig `yaml:"sftp"`

	// MaxFileSize is the largest file, in bytes, that will be read (0 = no
	// limit). A larger file is counted as failed with a clear error instead
	// of being loaded into memory.
	MaxFileSize int64 `yaml:"maxFileSize"`

	// Include and Exclude select files by base name with path.Match globs
	// (e.g. "*.xml"). A file is processed if Include is empty or any pattern
	// matches, and no Exclude pattern matches (Exclude wins).
	Include []string `yaml:"include"`
	Exclude []string `yaml:"exclude"`

	// MinAge skips files modified more recently than this (e.g. "30s"), so a
	// file that is still being uploaded is not read half-written; it is
	// picked up by a later run. 0 = no age check. For SFTP the server's
	// modification time is compared with this host's clock.
	MinAge time.Duration `yaml:"minAge"`

	// OnSuccess / OnFailure say what happens to each file once its outcome is
	// known: nothing (default), move into a directory, or delete. OnSuccess is
	// applied only after the batch commit is confirmed; a file whose commit
	// outcome is unknown is left untouched. OnFailure applies to files that
	// could not be read, parsed or inserted.
	OnSuccess FileAction `yaml:"onSuccess"`
	OnFailure FileAction `yaml:"onFailure"`

	// ClaimDir, when set, makes each file be renamed into this directory
	// before it is read. The rename is atomic, so two instances (or two
	// overlapping runs) can never process the same file: whoever loses the
	// rename skips it. Files stay in ClaimDir until OnSuccess / OnFailure
	// moves them on, so a file left there was interrupted or has an unknown
	// commit outcome and needs a look. Requires onSuccess.
	ClaimDir string `yaml:"claimDir"`
}

// FileAction is what to do with a file after processing it.
type FileAction struct {
	// Action is "none" (default), "move" or "delete".
	Action string `yaml:"action"`
	// Dir is the destination directory for "move", relative to the source
	// path (e.g. "archive"); it is created if missing, and a file is never
	// overwritten.
	Dir string `yaml:"dir"`
}

// SFTPConfig configures the SFTP source, either directly or via BTP.
type SFTPConfig struct {
	// Destination is an optional SAP BTP Destination Service entry name.
	// When set and a BTP Connectivity + Destination binding is present,
	// host/user/password are resolved from the Destination Service and
	// tunneled through the BTP Connectivity SOCKS5 proxy — the same
	// on-prem access pattern used by BlueFunda's BTP services.
	Destination string `yaml:"destination"`

	// Direct connection fields, used when Destination is empty (or no BTP
	// binding is available) — the portable, non-BTP path.
	Host           string `yaml:"host"`
	Port           string `yaml:"port"`
	User           string `yaml:"user"`
	Password       string `yaml:"password"`
	PrivateKeyPath string `yaml:"privateKeyPath"`

	// KnownHosts is the path to an OpenSSH known_hosts file used to verify
	// the server's host key. When empty, host keys are NOT verified (and a
	// warning is logged) — set it for any untrusted network.
	KnownHosts string `yaml:"knownHosts"`
}

// TargetConfig describes the database records are inserted into.
type TargetConfig struct {
	// DB selects the driver: "postgres" (default), "oracle" or "hana".
	DB string `yaml:"db"`

	// Table is the target table name, optionally schema-qualified
	// ("schema.table") for Postgres.
	Table string `yaml:"table"`

	// BatchSize overrides the driver's DB-aware default (0 = use default).
	BatchSize int `yaml:"batchSize"`

	// Destination is an optional SAP BTP Destination Service entry name
	// (Oracle and HANA only). When set and a BTP Connectivity + Destination binding
	// is present, host/port/user/password/service name are resolved from
	// the Destination Service, and traffic is tunneled through the BTP
	// Connectivity SOCKS5 proxy when the destination's ProxyType is
	// "OnPremise" — the same pattern used by BlueFunda's BTP services. Direct fields below
	// are used when Destination is empty.
	Destination string `yaml:"destination"`

	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	// Database is the Postgres database name, the Oracle service name, or
	// the HANA tenant database name (optional on HANA Cloud).
	Database string `yaml:"database"`
	Schema   string `yaml:"schema"`
	// SSLMode: postgres default "require" (lib/pq values); hana accepts
	// "require" (default, verified TLS), "skip-verify" or "disable".
	// Ignored by oracle.
	SSLMode string `yaml:"sslmode"`

	// SkipDuplicates counts a row rejected by a unique constraint as a
	// duplicate instead of a failure, so re-running the same files is safe and
	// quiet. It needs a unique constraint covering the user's idempotency key
	// (an XPath-mapped business ID from the XML, not the file name); xpro-oss
	// does not create one.
	SkipDuplicates bool `yaml:"skipDuplicates"`

	// Retry tunes the inline retry of a batch whose whole transaction failed
	// with a transient error. The zero value keeps the defaults: one retry
	// after 1 s, no jitter.
	Retry RetryConfig `yaml:"retry"`

	// StatementTimeout bounds one batch insert attempt (e.g. "30s"); 0 = no
	// per-batch deadline, only the run timeout applies. A batch that times
	// out is failed, never retried.
	StatementTimeout time.Duration `yaml:"statementTimeout"`
}

// RetryConfig is the retry policy for whole-batch transient failures. Partial
// failures and uncertain commits are never retried, whatever is set here.
type RetryConfig struct {
	// Attempts is the total number of tries per batch including the first:
	// 0 = default (2, i.e. one retry), 1 = never retry.
	Attempts int `yaml:"attempts"`
	// Delay is the pause before the first retry (0 = default 1s); it doubles
	// on each further retry.
	Delay time.Duration `yaml:"delay"`
	// MaxDelay caps the pause between retries (0 = no cap).
	MaxDelay time.Duration `yaml:"maxDelay"`
	// Jitter randomizes each pause in [0, delay], so replicas don't retry in
	// lockstep.
	Jitter bool `yaml:"jitter"`
}

// MappingField maps one value onto one target column. Exactly one of XPath
// or Const should be set: XPath extracts from the source file (an empty or
// absent XPath with no Const stores the entire raw file content); Const
// supplies a fixed literal instead — combine with ${VAR} expansion for e.g. a
// run ID that varies per deployment without varying per record. Const is a
// pointer so that an explicitly empty value (`const: ""`, or `${VAR}` that
// expands to nothing) stores an empty string rather than the raw file. Const
// takes precedence if both are set.
//
// Required makes a file fail when its XPath matches nothing, instead of
// silently storing an empty string. An element that is present but empty
// counts as a match. It needs an XPath and cannot be combined with Const.
type MappingField struct {
	Column   string  `yaml:"column"`
	XPath    string  `yaml:"xpath"`
	Const    *string `yaml:"const"`
	Required bool    `yaml:"required"`
}

// Load reads config.yaml (path defaults to "config.yaml"), rejects unknown
// keys (a typo like `xpth:` must not silently change what a mapping does),
// and expands ${VAR} references in every string field against the process
// environment. Expansion runs after parsing, so a value containing quotes,
// colons or newlines cannot alter the document's structure.
func Load(path string) (*AppConfig, error) {
	if path == "" {
		path = "config.yaml"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}

	var cfg AppConfig
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	expandStrings(reflect.ValueOf(&cfg).Elem())

	if err := cfg.Source.validateLifecycle(); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := validateGlobs(cfg.Source.Include, "source.include"); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := validateGlobs(cfg.Source.Exclude, "source.exclude"); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if cfg.Source.MinAge < 0 {
		return nil, fmt.Errorf("parse %s: source.minAge must not be negative", path)
	}

	if cfg.Source.Type == "" {
		cfg.Source.Type = "local"
	}
	if cfg.Target.DB == "" {
		cfg.Target.DB = "postgres"
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Source.MaxFileSize < 0 || cfg.MaxBatchBytes < 0 {
		return nil, fmt.Errorf("parse %s: maxFileSize and maxBatchBytes must not be negative", path)
	}
	return &cfg, nil
}

// validateLifecycle checks the onSuccess / onFailure / claimDir settings, so a
// typo fails startup instead of every run.
func (s SourceConfig) validateLifecycle() error {
	for field, a := range map[string]FileAction{"source.onSuccess": s.OnSuccess, "source.onFailure": s.OnFailure} {
		switch a.Action {
		case "", "none", "delete":
		case "move":
			if err := validRelDir(a.Dir); err != nil {
				return fmt.Errorf("%s.dir: %w", field, err)
			}
		default:
			return fmt.Errorf("%s.action %q: want none, move or delete", field, a.Action)
		}
	}
	if s.ClaimDir != "" {
		if err := validRelDir(s.ClaimDir); err != nil {
			return fmt.Errorf("source.claimDir: %w", err)
		}
		if a := s.OnSuccess.Action; a == "" || a == "none" {
			return errors.New("source.claimDir needs source.onSuccess (move or delete), or processed files would pile up in it")
		}
	}
	return nil
}

// validateGlobs rejects malformed path.Match patterns at load time, so a typo
// fails startup instead of every run.
func validateGlobs(patterns []string, field string) error {
	for _, p := range patterns {
		if _, err := path.Match(p, ""); err != nil {
			return fmt.Errorf("%s: pattern %q: %w", field, p, err)
		}
	}
	return nil
}

// validRelDir requires a clean directory path relative to the source root.
func validRelDir(dir string) error {
	if dir == "" || dir == "." {
		return errors.New("a directory is required")
	}
	if !fs.ValidPath(dir) {
		return fmt.Errorf("%q must be a relative path inside the source (no leading slash, no \"..\")", dir)
	}
	return nil
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expandEnv replaces ${VAR} references with the corresponding environment
// variable value. An unset variable expands to the empty string and is
// logged, since an empty password or path is almost never what was meant.
func expandEnv(in string) string {
	return envPattern.ReplaceAllStringFunc(in, func(match string) string {
		name := match[2 : len(match)-1]
		v, ok := os.LookupEnv(name)
		if !ok {
			slog.Warn("config references an unset environment variable", "var", name)
		}
		return v
	})
}

// expandStrings applies expandEnv to every string (and *string) reachable
// from v, recursing through structs and slices.
func expandStrings(v reflect.Value) {
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			v.SetString(expandEnv(v.String()))
		}
	case reflect.Pointer:
		if !v.IsNil() {
			expandStrings(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			expandStrings(v.Field(i))
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			expandStrings(v.Index(i))
		}
	}
}
