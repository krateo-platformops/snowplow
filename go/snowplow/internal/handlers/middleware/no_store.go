package middleware

import "net/http"

// NoStore marks every answer of the route it wraps as one that nobody may
// keep: neither the browser on its disk nor a proxy on the way. It is for a
// route whose answers depend on who asks. The header is set before next runs,
// so a refusal and an error carry it like a good answer; mount it in front of
// whatever can answer for the route, the sign-in check included.
func NoStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}
