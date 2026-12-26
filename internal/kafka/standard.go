//go:build !enterprise

package kafka

import (
	"errors"

	"github.com/twmb/franz-go/pkg/sasl"
)

func oidcSource(AuthOptions) (tokenSource, error) {
	return nil, errors.New("OIDC client credentials require the enterprise build")
}
func buildKerberos(AuthOptions) (sasl.Mechanism, error) {
	return nil, errors.New("GSSAPI requires the enterprise build")
}
