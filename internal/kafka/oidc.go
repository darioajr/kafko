//go:build enterprise

package kafka

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

func oidcSource(a AuthOptions) (tokenSource, error) {
	u, err := url.Parse(a.OAuthTokenURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("invalid OAuth endpoint: require HTTPS without userinfo or fragment")
	}
	secret := os.Getenv("KAFKO_OAUTH_CLIENT_SECRET")
	if secret == "" || a.SASLUsername == "" {
		return nil, errors.New("OIDC requires --sasl-username and KAFKO_OAUTH_CLIENT_SECRET")
	}
	tlsCfg, err := buildTLS(AuthOptions{TLS: true, TLSCAFile: a.OAuthCAFile})
	if err != nil {
		return nil, err
	}
	// Never send broker mTLS credentials to the identity provider.
	hc := &http.Client{
		Timeout:       10 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: tlsCfg, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	cfg := clientcredentials.Config{
		ClientID: a.SASLUsername, ClientSecret: secret,
		TokenURL: u.String(), Scopes: strings.Fields(a.OAuthScope),
		AuthStyle: oauth2.AuthStyleInHeader,
	}
	var mu sync.Mutex
	var cached *oauth2.Token
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if cached.Valid() {
			return cached.AccessToken, nil
		}
		token, err := cfg.Token(context.WithValue(ctx, oauth2.HTTPClient, hc))
		// RetrieveError can include arbitrary response bodies. Never log it.
		if err != nil || token == nil || token.AccessToken == "" || !strings.EqualFold(token.TokenType, "Bearer") || token.Expiry.IsZero() || !time.Now().Before(token.Expiry) {
			return "", errors.New("OAuth client credentials exchange failed or returned an invalid bearer token")
		}
		cached = token
		return token.AccessToken, nil
	}, nil
}
