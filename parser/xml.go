// Package parser parses XML files into generic model.Record values using a
// caller-supplied, config-driven field mapping. There is no hardcoded XML
// schema anywhere in xpro-oss — point it at any XML shape by editing the
// `mapping` section of config.yaml.
package parser

import (
	"bytes"
	"fmt"

	"github.com/bluefunda/xpro-oss/config"
	"github.com/bluefunda/xpro-oss/model"
	"gopkg.in/xmlpath.v2"
)

// Mapping is a precompiled config.MappingField — compiled once at startup so
// repeated Parse calls don't recompile XPath expressions per file. The
// compiled path is unexported: Compile is the only correct constructor, and
// this keeps the third-party xmlpath.Path type out of this package's public
// API (so swapping the underlying XPath library later isn't a breaking change).
type Mapping struct {
	Column   string
	Const    *string       // non-nil: use this literal value (even ""), ignore path
	Required bool          // a file whose path matches nothing fails to parse
	xpath    string        // source expression, for error messages
	path     *xmlpath.Path // nil (and Const nil): store the raw file content
}

// Compile precompiles the configured field mappings.
func Compile(fields []config.MappingField) ([]Mapping, error) {
	out := make([]Mapping, 0, len(fields))
	for _, f := range fields {
		if f.Required && f.Const != nil {
			return nil, fmt.Errorf("mapping %q: required cannot be combined with const", f.Column)
		}
		if f.Required && f.XPath == "" {
			return nil, fmt.Errorf("mapping %q: required needs an xpath", f.Column)
		}
		m := Mapping{Column: f.Column, Const: f.Const, Required: f.Required, xpath: f.XPath}
		if m.Const == nil && f.XPath != "" {
			path, err := xmlpath.Compile(f.XPath)
			if err != nil {
				return nil, fmt.Errorf("mapping %q: compile xpath %q: %w", f.Column, f.XPath, err)
			}
			m.path = path
		}
		out = append(out, m)
	}
	return out, nil
}

// Parse applies the compiled mapping to raw XML content, producing a Record.
// A missing XPath match yields an empty string for that column unless the
// mapping is Required, in which case Parse returns an error. An element that
// is present but empty always matches.
func Parse(sourceName string, raw []byte, mapping []Mapping) (model.Record, error) {
	root, err := xmlpath.Parse(bytes.NewReader(raw))
	if err != nil {
		return model.Record{}, fmt.Errorf("parse xml: %w", err)
	}

	rec := model.Record{SourceName: sourceName, Columns: make([]model.Column, len(mapping))}
	for i, m := range mapping {
		switch {
		case m.Const != nil:
			rec.Columns[i] = model.Column{Name: m.Column, Value: *m.Const}
		case m.path == nil:
			rec.Columns[i] = model.Column{Name: m.Column, Value: string(raw)}
		default:
			value, ok := m.path.String(root)
			if !ok && m.Required {
				return model.Record{}, fmt.Errorf("column %q: required path %q not found", m.Column, m.xpath)
			}
			rec.Columns[i] = model.Column{Name: m.Column, Value: value}
		}
	}
	return rec, nil
}
