package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

// RegistryOptions configures access to a Confluent-compatible Schema Registry.
// Secrets come from KAFKO_SCHEMA_REGISTRY_PASSWORD or
// KAFKO_SCHEMA_REGISTRY_TOKEN.
type RegistryOptions struct {
	URL      string
	Username string
	CAFile   string
	TLSFIPS  bool
	Logger   kgo.Logger // nil disables request logs
}

// Registry resolves Avro schemas and caches them by ID. It is not safe for
// concurrent use.
type Registry struct {
	client *sr.Client
	byID   map[int]*avro.Schema
}

// NewRegistry validates opts without contacting the registry.
func NewRegistry(opts RegistryOptions) (*Registry, error) {
	if opts.URL == "" {
		return nil, errors.New("avro requires --schema-registry or schema_registry_url in the profile")
	}
	u, err := url.Parse(opts.URL)
	// Do not echo the URL: it may contain a password.
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid schema registry URL: require http or https without userinfo, query or fragment")
	}
	password := os.Getenv("KAFKO_SCHEMA_REGISTRY_PASSWORD")
	token := os.Getenv("KAFKO_SCHEMA_REGISTRY_TOKEN")
	if opts.Username != "" && token != "" {
		return nil, errors.New("schema registry username and KAFKO_SCHEMA_REGISTRY_TOKEN are mutually exclusive")
	}
	if opts.Username == "" && password != "" {
		return nil, errors.New("KAFKO_SCHEMA_REGISTRY_PASSWORD requires --schema-registry-username")
	}
	if u.Scheme == "http" {
		if opts.TLSFIPS || opts.CAFile != "" {
			return nil, errors.New("--tls-fips and --schema-registry-ca require an https schema registry URL")
		}
		if (opts.Username != "" || token != "") && !isLoopback(u.Hostname()) {
			return nil, errors.New("schema registry credentials require an https URL")
		}
	}

	// Never send broker mTLS credentials to the registry.
	tlsCfg, err := buildTLS(AuthOptions{TLS: true, TLSFIPS: opts.TLSFIPS, TLSCAFile: opts.CAFile})
	if err != nil {
		return nil, fmt.Errorf("schema registry tls: %w", err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsCfg
	ropts := []sr.ClientOpt{
		sr.URLs(u.String()),
		sr.UserAgent("kafko"),
		sr.HTTPClient(&http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
			// A redirect could carry credentials to another endpoint.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}),
	}
	if opts.Username != "" {
		ropts = append(ropts, sr.BasicAuth(opts.Username, password))
	} else if token != "" {
		ropts = append(ropts, sr.BearerToken(token))
	}
	if opts.Logger != nil {
		ropts = append(ropts, sr.LogLevel(int8(opts.Logger.Level())), sr.LogFn(func(level int8, msg string, keyvals ...any) {
			opts.Logger.Log(kgo.LogLevel(level), "schema registry: "+msg, keyvals...)
		}))
	}
	client, err := sr.NewClient(ropts...)
	if err != nil {
		return nil, fmt.Errorf("schema registry: %w", err)
	}
	return &Registry{client: client, byID: make(map[int]*avro.Schema)}, nil
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

// AvroByID returns the schema registered under id.
func (r *Registry) AvroByID(ctx context.Context, id int) (*avro.Schema, error) {
	if s, ok := r.byID[id]; ok {
		return s, nil
	}
	registered, err := r.client.SchemaByID(ctx, id)
	if err != nil {
		return nil, registryError(fmt.Sprintf("schema ID %d", id), err)
	}
	return r.parse(ctx, id, registered)
}

// LatestAvro returns the ID and schema of the newest version of subject.
func (r *Registry) LatestAvro(ctx context.Context, subject string) (int, *avro.Schema, error) {
	latest, err := r.client.SchemaByVersion(ctx, subject, -1)
	if err != nil {
		return 0, nil, registryError(fmt.Sprintf("subject %q", subject), err)
	}
	s, err := r.parse(ctx, latest.ID, latest.Schema)
	return latest.ID, s, err
}

func (r *Registry) parse(ctx context.Context, id int, registered sr.Schema) (*avro.Schema, error) {
	// Names are unique within one schema and its references, but not across
	// the registry, so every top-level schema needs its own cache.
	var names avro.SchemaCache
	s, err := r.parseWithReferences(ctx, &names, make(map[string]bool), registered)
	if err != nil {
		return nil, fmt.Errorf("schema ID %d: %w", id, err)
	}
	r.byID[id] = s
	return s, nil
}

func (r *Registry) parseWithReferences(ctx context.Context, names *avro.SchemaCache, seen map[string]bool, registered sr.Schema) (*avro.Schema, error) {
	if registered.Type != sr.TypeAvro {
		return nil, fmt.Errorf("expected an Avro schema, got %s", registered.Type)
	}
	for _, ref := range registered.References {
		key := fmt.Sprintf("%s/%d", ref.Subject, ref.Version)
		if seen[key] {
			continue
		}
		seen[key] = true
		dep, err := r.client.SchemaByVersion(ctx, ref.Subject, ref.Version)
		if err != nil {
			return nil, registryError(fmt.Sprintf("reference %q version %d", ref.Subject, ref.Version), err)
		}
		if _, err := r.parseWithReferences(ctx, names, seen, dep.Schema); err != nil {
			return nil, fmt.Errorf("reference %q version %d: %w", ref.Subject, ref.Version, err)
		}
	}
	s, err := names.Parse(registered.Schema)
	if err != nil {
		return nil, fmt.Errorf("parse Avro schema: %w", err)
	}
	return s, nil
}

// registryError keeps the status but drops unstructured bodies, such as HTML
// pages returned by proxies.
func registryError(what string, err error) error {
	var re *sr.ResponseError
	if errors.As(err, &re) {
		if re.Message == "" {
			return fmt.Errorf("schema registry: %s: HTTP %d", what, re.StatusCode)
		}
		return fmt.Errorf("schema registry: %s: HTTP %d: %s", what, re.StatusCode, re.Message)
	}
	return fmt.Errorf("schema registry: %s: %w", what, err)
}
