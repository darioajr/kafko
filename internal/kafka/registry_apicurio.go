package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/twmb/avro"
)

var (
	errGlobalID = errors.New("global schema IDs need the Apicurio API, use a registry URL ending in /apis/registry/v3 or /apis/registry/v2")

	errConfluentOnly = errors.New("this needs the Confluent-compatible API, use a registry URL ending in /apis/ccompat/v7")
)

func apicurioVersion(path string) string {
	path = strings.TrimSuffix(path, "/")
	for _, version := range []string{"v2", "v3"} {
		if strings.HasSuffix(path, "/apis/registry/"+version) {
			return version
		}
	}
	return ""
}

// Apicurio reports whether the registry is accessed with Apicurio's own API.
func (r *Registry) Apicurio() bool { return r.apicurio != "" }

type apicurioReference struct {
	GroupID    string `json:"groupId"`
	ArtifactID string `json:"artifactId"`
	Version    string `json:"version"`
}

func (ref apicurioReference) path() string {
	group := ref.GroupID
	if group == "" {
		group = "default"
	}
	return "/groups/" + url.PathEscape(group) + "/artifacts/" + url.PathEscape(ref.ArtifactID) + "/versions/" + url.PathEscape(ref.Version)
}

func (r *Registry) apicurioAvro(ctx context.Context, ref SchemaRef) (*avro.Schema, error) {
	if ref.GUID != "" {
		return nil, errConfluentOnly
	}
	path := fmt.Sprintf("/ids/contentIds/%d", ref.ID)
	if ref.Global {
		path = fmt.Sprintf("/ids/globalIds/%d", ref.ID)
	}
	var names avro.SchemaCache
	s, err := r.apicurioParse(ctx, &names, make(map[apicurioReference]bool), ref.String(), path, path)
	if err != nil {
		return nil, err
	}
	r.avro[ref] = s
	return s, nil
}

// apicurioParse parses the references of a schema before the schema itself.
func (r *Registry) apicurioParse(ctx context.Context, names *avro.SchemaCache, seen map[apicurioReference]bool, what, contentPath, basePath string) (*avro.Schema, error) {
	var content json.RawMessage
	if err := r.client.Do(ctx, http.MethodGet, contentPath, nil, &content); err != nil {
		return nil, registryError(what, err)
	}
	var refs []apicurioReference
	if err := r.client.Do(ctx, http.MethodGet, basePath+"/references", nil, &refs); err != nil {
		return nil, registryError(what+" references", err)
	}
	for _, ref := range refs {
		if seen[ref] {
			continue
		}
		seen[ref] = true
		base := ref.path()
		contentPath := base
		if r.apicurio == "v3" {
			contentPath += "/content"
		}
		if _, err := r.apicurioParse(ctx, names, seen, fmt.Sprintf("reference %q version %s", ref.ArtifactID, ref.Version), contentPath, base); err != nil {
			return nil, err
		}
	}
	s, err := names.Parse(string(content))
	if err != nil {
		return nil, fmt.Errorf("%s: parse Avro schema: %w", what, err)
	}
	return s, nil
}
