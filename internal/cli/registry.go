package cli

import (
	"github.com/darioajr/kafko/internal/config"
	"github.com/darioajr/kafko/internal/kafka"
	"github.com/spf13/cobra"
)

type registryFlags struct {
	url, username, caFile string
}

func (f *registryFlags) register(cmd *cobra.Command) {
	pf := cmd.Flags()
	pf.StringVar(&f.url, "schema-registry", "", "Confluent-compatible Schema Registry URL (for -f avro and -f proto)")
	pf.StringVar(&f.username, "schema-registry-username", "", "registry username, with KAFKO_SCHEMA_REGISTRY_PASSWORD")
	pf.StringVar(&f.caFile, "schema-registry-ca", "", "PEM CA for the registry")
}

// open merges the flags on top of the active profile.
func (f *registryFlags) open(cmd *cobra.Command) (*kafka.Registry, error) {
	cfg, err := config.Load(globalOpts.ConfigDir)
	if err != nil {
		return nil, err
	}
	prof, err := cfg.Resolve(globalOpts.Profile)
	if err != nil {
		return nil, err
	}
	return kafka.NewRegistry(kafka.RegistryOptions{
		URL:      pickString(f.url, prof.SchemaRegistryURL),
		Username: pickString(f.username, prof.SchemaRegistryUsername),
		CAFile:   pickString(f.caFile, prof.SchemaRegistryCAFile),
		TLSFIPS:  globalOpts.TLSFIPS || prof.TLSFIPS,
		Logger:   verboseLogger(cmd),
	})
}
