package redact

import "testing"

func TestURLOrigin_ShowsSchemeHostAndPortOnly(t *testing.T) {
	for raw, want := range map[string]string{
		"":                                    "",
		"https://h.example":                   "https://h.example",
		"https://h.example:6443/hook/x?k=v#f": "https://h.example:6443",
		"HTTPS://u:p@H.example/x":             "https://H.example",
		"http://[::1]:8080/x":                 "http://[::1]:8080",
		"h.example:6443":                      URLUnparseable,
		"u:p@h.example/x":                     URLUnparseable,
		"//h.example/x":                       URLUnparseable,
		"https://":                            URLUnparseable,
		"http://:8080/x":                      URLUnparseable,
		"https://u:12/x@h.example":            URLUnparseable,
		"https://u:p/x@h.example":             URLUnparseable,
		"https://h.example/x\x7f":             URLUnparseable,
	} {
		if got := URLOrigin(raw); got != want {
			t.Errorf("RED: URLOrigin(%q) = %q, want %q", raw, got, want)
		}
	}
}
