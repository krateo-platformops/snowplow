package credhttp

// plumbing_clients.go — the clients plumbing builds, handed out by credhttp
// only (#1359).
//
// THE FENCE. Outside this package no code may build or send on a client of
// plumbing's: nothing outside credhttp imports plumbing/dialguard, calls
// plumbing/http/request's HTTPClientForEndpoint or Do, or calls jwtutil's
// NewJWKSKeySource or WithJWKSHTTPClient
// (plumbing_client_fence_1359_test.go, type-checked over every build of the
// module). So every plumbing client snowplow sends on comes from here or from
// Do (do.go), each built on plumbing's guarded path: dialguard.RoundTripper,
// which on js/wasm sets fetch's redirect mode "error" and credentials mode
// "omit" (egress_js.go). Each client is exactly the one plumbing builds.

import (
	"net/http"
	"time"

	"github.com/krateo-platformops/plumbing/dialguard"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/jwtutil"
)

// PlumbingEndpointClient is plumbing's client for ep (request.HTTPClientForEndpoint),
// built from a copy of ep without Debug so plumbing never installs its wire
// dump (#1112 D4). It is the plumbing branch
// of a stage fetch (restactions/api endpoints_tls.go); like
// HTTPClientForEndpoint, it can return a client alongside an error. ep's
// proxy-url is checked first, so plumbing never reports one it cannot read.
func PlumbingEndpointClient(ep *endpoints.Endpoint, ri *request.RequestInfo) (*http.Client, error) {
	if _, err := EndpointProxy(ep); err != nil {
		return nil, err
	}
	return request.HTTPClientForEndpoint(WithoutPlumbingWireDump(ep), ri)
}

// JWKSKeySource is jwtutil.NewJWKSKeySource(url, opts...) with the client
// plumbing builds by default (dialguard.Client) at timeout, and a line in the log
// when a fetch fails (key_set.go). The caller cannot
// replace the client: jwtutil's
// WithJWKSHTTPClient is fenced to this package. timeout must be positive (main
// refuses any other at startup).
func JWKSKeySource(url string, timeout time.Duration, opts ...jwtutil.JWKSOption) jwtutil.KeySource {
	cli := dialguard.Client(timeout)
	s := &keySet{next: cli.Transport}
	cli.Transport = s
	all := append([]jwtutil.JWKSOption{jwtutil.WithJWKSHTTPClient(cli)}, opts...)
	s.source = jwtutil.NewJWKSKeySource(url, all...)
	return s
}
