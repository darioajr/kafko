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
	"google.golang.org/protobuf/reflect/protoreflect"
)

// RegistryOptions configures access to a Schema Registry. The URL selects the
// API: Apicurio's own when the path ends in /apis/registry/v2 or v3, and the
// Confluent API otherwise.
// Secrets come from KAFKO_SCHEMA_REGISTRY_PASSWORD or
// KAFKO_SCHEMA_REGISTRY_TOKEN.
type RegistryOptions struct {
	URL      string
	Username string
	CAFile   string
	TLSFIPS  bool
	Global   bool       // record IDs are Apicurio global IDs
	Logger   kgo.Logger // nil disables request logs
}

// Registry resolves Avro and Protobuf schemas and caches them. It is not safe
// for concurrent use.
type Registry struct {
	client   *sr.Client
	apicurio string // "v2" or "v3" when the URL is Apicurio's own API
	avro     map[SchemaRef]*avro.Schema
	proto    map[SchemaRef]protoreflect.FileDescriptor
}

// SchemaRef identifies a registered schema by GUID, or by ID when GUID is empty.
// Apicurio numbers content and artifact versions separately, so the same number
// can be two different schemas.
type SchemaRef struct {
	ID     int
	Global bool // ID is an Apicurio global ID
	GUID   string
}

func (r SchemaRef) String() string {
	if r.GUID != "" {
		return "schema GUID " + r.GUID
	}
	if r.Global {
		return fmt.Sprintf("schema global ID %d", r.ID)
	}
	return fmt.Sprintf("schema ID %d", r.ID)
}

// NewRegistry validates opts without contacting the registry.
func NewRegistry(opts RegistryOptions) (*Registry, error) {
	if opts.URL == "" {
		return nil, errors.New("this format requires --schema-registry or schema_registry_url in the profile")
	}
	u, err := url.Parse(opts.URL)
	// Do not echo the URL: it may contain a password.
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid schema registry URL: require http or https without userinfo, query or fragment")
	}
	apicurio := apicurioVersion(u.Path)
	if opts.Global && apicurio == "" {
		return nil, errGlobalID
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
	if apicurio != "" {
		// Apicurio's API refuses the Confluent media type.
		ropts = append(ropts, sr.PreReq(func(req *http.Request) error {
			req.Header.Set("Accept", "application/json, */*;q=0.1")
			return nil
		}))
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
	return &Registry{
		client:   client,
		apicurio: apicurio,
		avro:     make(map[SchemaRef]*avro.Schema),
		proto:    make(map[SchemaRef]protoreflect.FileDescriptor),
	}, nil
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func (r *Registry) fetch(ctx context.Context, ref SchemaRef) (sr.Schema, error) {
	if ref.Global {
		return sr.Schema{}, errGlobalID
	}
	var s sr.Schema
	var err error
	if ref.GUID != "" {
		var found sr.SubjectSchema
		found, err = r.client.SchemaByGUID(ctx, ref.GUID)
		s = found.Schema
	} else {
		s, err = r.client.SchemaByID(ctx, ref.ID)
	}
	if err != nil {
		return s, registryError(ref.String(), err)
	}
	return s, nil
}

// Avro returns the Avro schema registered under ref.
func (r *Registry) Avro(ctx context.Context, ref SchemaRef) (*avro.Schema, error) {
	if s, ok := r.avro[ref]; ok {
		return s, nil
	}
	if r.apicurio != "" {
		return r.apicurioAvro(ctx, ref)
	}
	registered, err := r.fetch(ctx, ref)
	if err != nil {
		return nil, err
	}
	return r.parse(ctx, ref, registered)
}

// LatestAvro returns the ID and schema of the newest version of subject.
func (r *Registry) LatestAvro(ctx context.Context, subject string) (int, *avro.Schema, error) {
	if r.apicurio != "" {
		return 0, nil, errConfluentOnly
	}
	latest, err := r.client.SchemaByVersion(ctx, subject, -1)
	if err != nil {
		return 0, nil, registryError(fmt.Sprintf("subject %q", subject), err)
	}
	s, err := r.parse(ctx, SchemaRef{ID: latest.ID}, latest.Schema)
	return latest.ID, s, err
}

func (r *Registry) parse(ctx context.Context, ref SchemaRef, registered sr.Schema) (*avro.Schema, error) {
	// Names are unique within one schema and its references, but not across
	// the registry, so every top-level schema needs its own cache.
	var names avro.SchemaCache
	s, err := r.parseWithReferences(ctx, &names, make(map[string]bool), registered)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ref, err)
	}
	r.avro[ref] = s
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
