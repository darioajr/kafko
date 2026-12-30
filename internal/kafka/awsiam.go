package kafka

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/processcreds"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/aws"
)

const mskIAM = "AWS_MSK_IAM"

// buildMSKIAM signs in to Amazon MSK with the default AWS credential chain:
// environment, shared profiles, web identity, and container or instance roles.
func buildMSKIAM(a AuthOptions) (sasl.Mechanism, error) {
	if !a.tlsEnabled() || a.TLSInsecure {
		return nil, errors.New(mskIAM + " requires verified TLS")
	}
	// A password can come from KAFKO_SASL_PASSWORD, meant for the other
	// cluster of a tap, so it is ignored.
	if a.SASLUsername != "" {
		return nil, errors.New(mskIAM + " uses AWS credentials, remove the SASL username")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var opts []func(*config.LoadOptions) error
	if a.AWSProfile != "" {
		opts = append(opts, config.WithSharedConfigProfile(a.AWSProfile))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}
	// Missing credentials would otherwise be retried with every connection.
	if _, err := retrieveAWS(ctx, cfg.Credentials); err != nil {
		return nil, err
	}
	// The provider caches credentials and renews them before they expire.
	// franz-go asks again for every new or renewed session.
	return aws.ManagedStreamingIAM(func(ctx context.Context) (aws.Auth, error) {
		return retrieveAWS(ctx, cfg.Credentials)
	}), nil
}

func retrieveAWS(ctx context.Context, provider awssdk.CredentialsProvider) (aws.Auth, error) {
	c, err := provider.Retrieve(ctx)
	if err != nil {
		// These errors can quote the output of credential_process, which
		// contains the secret key.
		var pe *processcreds.ProviderError
		if errors.As(err, &pe) {
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				return aws.Auth{}, fmt.Errorf("AWS credential_process failed: %s", exit.ProcessState)
			}
			return aws.Auth{}, errors.New("AWS credential_process failed or returned invalid output")
		}
		return aws.Auth{}, fmt.Errorf("get AWS credentials: %w", err)
	}
	return aws.Auth{AccessKey: c.AccessKeyID, SecretKey: c.SecretAccessKey, SessionToken: c.SessionToken, UserAgent: "kafko"}, nil
}
