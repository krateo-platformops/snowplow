package credhttp

// endpoint_settings.go — an endpoint's server-url and proxy-url are checked
// before they are used.
//
// A refusal is a fixed text: which setting is wrong and what it must be, never
// what it holds. The stage it is reported on names the endpoint.

import (
	"errors"
	"net/http"
	"net/url"

	"github.com/krateo-platformops/plumbing/endpoints"
)

var (
	errServerURL = errors.New("the endpoint's server-url must be an absolute http or https URL with a host, without spaces or line breaks")
	errProxyURL  = errors.New("the endpoint's proxy-url must be an http, https or socks5 URL with a host and without a path, query, fragment, spaces or line breaks")
)

// EndpointURL is the URL of path on the endpoint at serverURL (RequestURL),
// parsed. serverURL is checked on its own first, so the host of the result is
// serverURL's and a parse error is about path.
func EndpointURL(serverURL, path string) (*url.URL, error) {
	// url.Parse lower-cases the scheme.
	u, err := url.Parse(serverURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, errServerURL
	}
	return url.Parse(RequestURL(serverURL, path))
}

// EndpointProxy is the proxy requests to ep go through: ep's proxy-url, or the
// process's own proxy settings when ep has none (what client-go and plumbing
// both use then). The schemes are the ones plumbing takes. A proxy-url is a
// scheme, optional user info, a host and a port; a single "/" may follow.
func EndpointProxy(ep *endpoints.Endpoint) (func(*http.Request) (*url.URL, error), error) {
	if ep == nil || ep.ProxyURL == "" {
		return http.ProxyFromEnvironment, nil
	}
	u, err := url.Parse(ep.ProxyURL)
	if err != nil {
		return nil, errProxyURL
	}
	switch u.Scheme {
	case "http", "https", "socks5":
	default:
		return nil, errProxyURL
	}
	if u.Hostname() == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errProxyURL
	}
	return http.ProxyURL(u), nil
}
