package format

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/term"
)

type jsonFormatter struct{ opts Options }

type jsonRecord struct {
	Topic         string         `json:"topic"`
	Partition     int32          `json:"partition"`
	Offset        int64          `json:"offset"`
	Timestamp     int64          `json:"timestamp_ms"`
	Key           any            `json:"key,omitempty"`
	Value         any            `json:"value"`
	Headers       map[string]any `json:"headers,omitempty"`
	HeaderEntries []headerEntry  `json:"header_entries,omitempty"`
}

func (f *jsonFormatter) WriteRecord(w io.Writer, r *kgo.Record) error {
	rec := jsonRecord{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp.UnixMilli(),
		Key:       keyAsJSON(r.Key),
		Value:     valueAsJSON(r.Value),
	}
	if key, ok := jsonSchemaPayload(r.Key); ok {
		rec.Key = json.RawMessage(key)
	}
	if value, ok := jsonSchemaPayload(r.Value); ok {
		rec.Value = json.RawMessage(value)
	}
	if f.opts.Headers {
		rec.setHeaders(r.Headers)
	}
	return writeJSON(w, rec, f.opts.Pretty)
}

// jsonSchemaPayload removes the registry header from a JSON Schema value. It
// has 5 bytes, or 9 with an 8-byte Apicurio ID. The header starts with a zero byte, which never starts valid JSON, so
// no registry lookup is needed. Bare numbers are left alone, because a short
// Avro or Protobuf payload can look like one.
func jsonSchemaPayload(b []byte) ([]byte, bool) {
	for _, size := range []int{5, 9} {
		if len(b) > size && b[0] == 0 && strings.ContainsRune(`{["tfn`, rune(b[size])) && json.Valid(b[size:]) {
			return b[size:], true
		}
	}
	return nil, false
}

// keyAsJSON returns nil for an empty key so that omitempty drops it.
func keyAsJSON(k []byte) any {
	if len(k) == 0 {
		return nil
	}
	return string(k)
}

// valueAsJSON returns the raw value as JSON if it parses; otherwise as a string.
func valueAsJSON(v []byte) any {
	if json.Valid(v) {
		return json.RawMessage(v)
	}
	return string(v)
}

func writeJSON(w io.Writer, v any, pretty bool) error {
	if !pretty {
		return json.NewEncoder(w).Encode(v)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	if ShouldColorize(w) {
		_, err := w.Write(colorizeJSON(buf.Bytes()))
		return err
	}
	_, err := w.Write(buf.Bytes())
	return err
}

// ShouldColorize returns true when the writer is a TTY and the user did not
// disable colors via NO_COLOR (https://no-color.org).
func ShouldColorize(w io.Writer) bool {
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	type fder interface{ Fd() uintptr }
	f, ok := w.(fder)
	if !ok {
		return false
	}
	return term.IsTerminal(int(f.Fd()))
}

// Only the tokens in indented encoding/json output need highlighting.
// Loading a general-purpose lexer registry here penalizes every CLI command.
var jsonToken = regexp.MustCompile(`"(?:[^"\\]|\\.)*":?|true|false|null|-?[0-9][0-9.eE+-]*|[][{},:]`)

func colorizeJSON(src []byte) []byte {
	return jsonToken.ReplaceAllFunc(src, func(token []byte) []byte {
		const punctuation = "\x1b[38;2;248;248;242m"
		color := punctuation
		switch token[0] {
		case '"':
			if token[len(token)-1] == ':' {
				return []byte("\x1b[38;2;249;38;114m" + string(token[:len(token)-1]) + punctuation + ":\x1b[0m")
			}
			color = "\x1b[38;2;230;219;116m"
		case 't', 'f', 'n':
			color = "\x1b[38;2;102;217;239m"
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			color = "\x1b[38;2;174;129;255m"
		}
		return []byte(color + string(token) + "\x1b[0m")
	})
}

// encoding/json encodes []byte as base64, preserving null versus empty.
type headerEntry struct {
	Key   string `json:"key"`
	Value []byte `json:"value_base64"`
}

func (rec *jsonRecord) setHeaders(headers []kgo.RecordHeader) {
	if len(headers) == 0 {
		return
	}
	rec.Headers = make(map[string]any, len(headers))
	exact := false
	for _, h := range headers {
		var value any
		if h.Value != nil {
			if utf8.Valid(h.Value) {
				value = string(h.Value)
			} else {
				exact = true
			}
		}
		prev, exists := rec.Headers[h.Key]
		if !exists {
			rec.Headers[h.Key] = value
			continue
		}
		exact = true
		values, ok := prev.([]any)
		if !ok {
			values = []any{prev}
		}
		rec.Headers[h.Key] = append(values, value)
	}
	if exact {
		rec.HeaderEntries = make([]headerEntry, len(headers))
		for i, h := range headers {
			rec.HeaderEntries[i] = headerEntry{Key: h.Key, Value: h.Value}
		}
	}
}
