package kafka

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func clearRegistryEnv(t *testing.T) {
	t.Setenv("KAFKO_SCHEMA_REGISTRY_PASSWORD", "")
	t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", "")
}

func TestNewRegistry_Validation(t *testing.T) {
	for name, tc := range map[string]struct {
		opts            RegistryOptions
		password, token string
		want            string
	}{
		"missing URL":       {want: "requires --schema-registry"},
		"no scheme":         {opts: RegistryOptions{URL: "registry:8081"}, want: "invalid schema registry URL"},
		"userinfo":          {opts: RegistryOptions{URL: "https://u:hunter2@registry"}, want: "invalid schema registry URL"},
		"basic over http":   {opts: RegistryOptions{URL: "http://registry", Username: "u"}, password: "p", want: "require an https"},
		"token over http":   {opts: RegistryOptions{URL: "http://registry"}, token: "t", want: "require an https"},
		"both credentials":  {opts: RegistryOptions{URL: "https://registry", Username: "u"}, token: "t", want: "mutually exclusive"},
		"password no user":  {opts: RegistryOptions{URL: "https://registry"}, password: "p", want: "requires --schema-registry-username"},
		"FIPS over http":    {opts: RegistryOptions{URL: "http://localhost", TLSFIPS: true}, want: "require an https"},
		"loopback is valid": {opts: RegistryOptions{URL: "http://127.0.0.1:8081", Username: "u"}, password: "p"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("KAFKO_SCHEMA_REGISTRY_PASSWORD", tc.password)
			t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", tc.token)
			_, err := NewRegistry(tc.opts)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Fatal("error exposes the password")
			}
		})
	}
}

func TestRegistry_References(t *testing.T) {
	clearRegistryEnv(t)
	ref := func(name string) map[string]any {
		return map[string]any{"name": name, "subject": name, "version": 1}
	}
	// Order uses A and B, which both use Money.
	responses := map[string]any{
		"/schemas/ids/1": map[string]any{
			"schema":     `{"type":"record","name":"Order","fields":[{"name":"a","type":"A"},{"name":"b","type":"B"}]}`,
			"references": []any{ref("A"), ref("B")},
		},
		"/subjects/A/versions/1": map[string]any{
			"schema": `{"type":"record","name":"A","fields":[{"name":"m","type":"Money"}]}`, "references": []any{ref("Money")},
		},
		"/subjects/B/versions/1": map[string]any{
			"schema": `{"type":"record","name":"B","fields":[{"name":"m","type":"Money"}]}`, "references": []any{ref("Money")},
		},
		"/subjects/Money/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Money","fields":[{"name":"cents","type":"long"}]}`,
		},
		// The same name with another definition must not conflict.
		"/schemas/ids/2": map[string]any{"schema": `{"type":"record","name":"Order","fields":[{"name":"id","type":"int"}]}`},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(responses[r.URL.Path])
	}))
	defer srv.Close()
	reg, err := NewRegistry(RegistryOptions{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	s, err := reg.Avro(context.Background(), SchemaRef{ID: 1})
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if _, err := s.Decode([]byte{2, 4}, &v); err != nil {
		t.Fatal(err)
	}
	if got, err := s.EncodeJSON(v); err != nil || string(got) != `{"a":{"m":{"cents":1}},"b":{"m":{"cents":2}}}` {
		t.Fatalf("got %s, %v", got, err)
	}
	if _, err := reg.Avro(context.Background(), SchemaRef{ID: 2}); err != nil {
		t.Fatal(err)
	}
}

func TestRegistry_TLSAndCredentials(t *testing.T) {
	clearRegistryEnv(t)
	var auth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"schema":"\"string\""}`))
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	fetch := func(opts RegistryOptions) error {
		t.Helper()
		opts.URL = srv.URL
		reg, err := NewRegistry(opts)
		if err != nil {
			t.Fatal(err)
		}
		_, err = reg.Avro(context.Background(), SchemaRef{ID: 1})
		return err
	}
	if err := fetch(RegistryOptions{}); err == nil {
		t.Fatal("expected an untrusted certificate error")
	}
	t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", "tok")
	if err := fetch(RegistryOptions{CAFile: ca}); err != nil || auth != "Bearer tok" {
		t.Fatalf("bearer: %v %q", err, auth)
	}
	t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", "")
	t.Setenv("KAFKO_SCHEMA_REGISTRY_PASSWORD", "p")
	if err := fetch(RegistryOptions{CAFile: ca, Username: "u"}); err != nil || auth != "Basic dTpw" {
		t.Fatalf("basic: %v %q", err, auth)
	}
}

func TestRegistry_DoesNotFollowRedirects(t *testing.T) {
	clearRegistryEnv(t)
	followed := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			followed = true
			return
		}
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer srv.Close()
	reg, err := NewRegistry(RegistryOptions{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Avro(context.Background(), SchemaRef{ID: 1}); err == nil || !strings.Contains(err.Error(), "HTTP 302") || followed {
		t.Fatalf("got %v, followed=%v", err, followed)
	}
}
