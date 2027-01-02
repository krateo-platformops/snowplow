package main

import (
	"fmt"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
)

// corsOrigins reads CORS_ALLOWED_ORIGINS, the comma-separated origins whose pages
// may read snowplow's answers in a browser. Without a value every origin may, as with
// "*". An entry has to be written as a browser sends it: one that differs would never
// match, so it is an error and snowplow does not start. The chart refuses the same
// entries (corsAllowedOrigins in _helpers.tpl); testdata/allowed-origins.json holds both
// to one list.
func corsOrigins(setting string) ([]string, error) {
	if strings.TrimSpace(setting) == "" {
		return []string{"*"}, nil
	}
	origins := strings.Split(setting, ",")
	for i, o := range origins {
		o = strings.TrimSpace(o)
		if o == "*" && len(origins) > 1 {
			return nil, fmt.Errorf(`entry %q means every origin, so it has to be the only one`, o)
		}
		if o != "*" && !browserOrigin(o) {
			return nil, fmt.Errorf("entry %q is not an origin as a browser sends it: http:// or https://, a host in lower case, "+
				"a port only if it isn't 443 for https or 80 for http, and nothing after that, no / either", o)
		}
		origins[i] = o
	}
	return origins, nil
}

var (
	originShape = regexp.MustCompile(`^(https?)://([a-z0-9_-]+(?:\.[a-z0-9_-]+)*\.?|\[[0-9a-f:]+\])(?::([1-9][0-9]*))?$`)

	// A browser reads a host that ends in a number as an IPv4 address.
	endsInNumber = regexp.MustCompile(`(^|\.)([0-9]+|0x[0-9a-f]*)\.?$`)
)

// browserOrigin reports whether s is an http or https origin in the one spelling a
// browser uses for it (the URL standard's serialization of an origin).
func browserOrigin(s string) bool {
	m := originShape.FindStringSubmatch(s)
	if m == nil {
		return false
	}
	scheme, host, port := m[1], m[2], m[3]
	if port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil || scheme == "https" && port == "443" || scheme == "http" && port == "80" {
			return false
		}
	}
	if strings.HasPrefix(host, "[") {
		ip, err := netip.ParseAddr(host[1 : len(host)-1])
		return err == nil && "["+browserIPv6(ip)+"]" == host
	}
	if endsInNumber.MatchString(host) {
		ip, err := netip.ParseAddr(host)
		return err == nil && ip.String() == host
	}
	return true
}

// browserIPv6 is ip as a browser writes it. That is netip's form, but for an IPv4
// address inside an IPv6 one, which a browser writes in hexadecimal too.
func browserIPv6(ip netip.Addr) string {
	if !ip.Is4In6() {
		return ip.String()
	}
	b := ip.As16()
	return fmt.Sprintf("::ffff:%x:%x", uint16(b[12])<<8|uint16(b[13]), uint16(b[14])<<8|uint16(b[15]))
}
