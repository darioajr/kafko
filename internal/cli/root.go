// Package cli wires kafko's cobra command tree.
package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

// Build-time variables, populated via -ldflags by goreleaser / make.
var (
	Version = "dev"
	Commit  = "none"
	Date    = "unknown"
)

type globalOptions struct {
	TLSFIPS           bool
	OAuthTokenFile    string
	OAuthTokenURL     string
	OAuthScope        string
	OAuthCAFile       string
	KerberosService   string
	KerberosKeytab    string
	KerberosPrincipal string
	Brokers           []string
	Profile           string
	ConfigDir         string
	TLS               bool
	TLSCA             string
	TLSCert           string
	TLSKey            string
	TLSInsecure       bool
	SASLMechanism     string
	SASLUsername      string
	SASLPassword      string
	AWSProfile        string
	Timeout           int
	Verbose           bool
}

var globalOpts = &globalOptions{}

// NewRootCmd returns the root cobra command with every subcommand and
// persistent flag wired up. Each call returns a fresh tree, so tests can
// build and execute commands in isolation.
func NewRootCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "kafko",
		Short: "kafko — speak Kafka from your terminal",
		Long: `kafko is a modern, container-friendly Kafka CLI.

Produce, consume, and inspect Kafka topics with a Unix pipe philosophy.
No JVM, no librdkafka — just a single static binary.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, Date),
	}

	pf := cmd.PersistentFlags()
	pf.StringSliceVarP(&globalOpts.Brokers, "brokers", "b", nil, "Kafka bootstrap brokers (comma-separated)")
	pf.StringVarP(&globalOpts.Profile, "profile", "c", "", "config profile name")
	pf.StringVar(&globalOpts.ConfigDir, "config-dir", "", "override config directory (default: $XDG_CONFIG_HOME/kafko)")
	pf.BoolVar(&globalOpts.TLS, "tls", false, "enable TLS")
	pf.StringVar(&globalOpts.TLSCA, "tls-ca", "", "CA certificate file")
	pf.StringVar(&globalOpts.TLSCert, "tls-cert", "", "client certificate file (mTLS)")
	pf.StringVar(&globalOpts.TLSKey, "tls-key", "", "client key file (mTLS)")
	pf.BoolVar(&globalOpts.TLSInsecure, "tls-insecure", false, "skip TLS verification (DANGEROUS)")
	pf.BoolVar(&globalOpts.TLSFIPS, "tls-fips", false, "require verified TLS with a frozen Go cryptographic module in FIPS mode")
	pf.StringVar(&globalOpts.OAuthTokenFile, "oauth-token-file", "", "file containing the OAuth bearer token")
	pf.StringVar(&globalOpts.OAuthTokenURL, "oauth-token-url", "", "HTTPS client credentials endpoint (enterprise)")
	pf.StringVar(&globalOpts.OAuthScope, "oauth-scope", "", "space-separated OAuth scopes")
	pf.StringVar(&globalOpts.OAuthCAFile, "oauth-ca-file", "", "PEM CA for the token endpoint")
	pf.StringVar(&globalOpts.KerberosService, "kerberos-service", "", "GSSAPI service name (default kafka)")
	pf.StringVar(&globalOpts.KerberosKeytab, "kerberos-keytab", "", "Kerberos keytab path (enterprise)")
	pf.StringVar(&globalOpts.KerberosPrincipal, "kerberos-principal", "", "client principal, for example app@EXAMPLE.COM")
	pf.StringVar(&globalOpts.SASLMechanism, "sasl-mechanism", "", "SASL mechanism: PLAIN|SCRAM-SHA-256|SCRAM-SHA-512|OAUTHBEARER|GSSAPI|AWS_MSK_IAM")
	pf.StringVar(&globalOpts.SASLUsername, "sasl-username", "", "SASL username or OIDC client ID")
	pf.StringVar(&globalOpts.SASLPassword, "sasl-password", "", "legacy password option, prefer KAFKO_SASL_PASSWORD")
	pf.StringVar(&globalOpts.AWSProfile, "aws-profile", "", "shared AWS profile for AWS_MSK_IAM (default: AWS_PROFILE)")
	pf.IntVar(&globalOpts.Timeout, "timeout", 30, "command timeout in seconds (admin ops)")
	pf.BoolVarP(&globalOpts.Verbose, "verbose", "v", false, "log client activity to stderr")

	cmd.AddCommand(
		newConsumeCmd(),
		newProduceCmd(),
		newTapCmd(),
		newTopicsCmd(),
		newGroupsCmd(),
		newMetadataCmd(),
		newTUICmd(),
		newVersionCmd(),
	)

	return cmd
}

// Execute runs the root command against os.Args. It is the entrypoint
// invoked from cmd/kafko/main.go.
func Execute() error {
	return NewRootCmd().Execute()
}
