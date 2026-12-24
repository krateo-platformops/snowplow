package handlers

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"sigs.k8s.io/yaml"
)

func Converter() http.Handler {
	return &convertHandler{}
}

var _ http.Handler = (*convertHandler)(nil)

type convertHandler struct{}

// ServeHTTP converts YAML to JSON or JSON to YAML, by the Content-Type
// header. The handler is not mounted (POST /convert is commented out of the
// route table), so it carries no OpenAPI annotation: the spec lists only the
// routes snowplow serves (#1831).
func (r *convertHandler) ServeHTTP(wri http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		response.MethodNotAllowed(wri, errors.New("only POST method is allowed"))
		return
	}

	body, err := io.ReadAll(io.LimitReader(req.Body, MaxBodySize))
	if err != nil {
		response.InternalError(wri, err)
		return
	}
	defer req.Body.Close()

	contentType := req.Header.Get("Content-Type")
	toJSON := (strings.Contains(contentType, "application/x-yaml") || strings.Contains(contentType, "text/yaml"))
	toYAML := strings.Contains(contentType, "application/json")

	log := xcontext.Logger(req.Context())

	if toJSON {
		log.Debug("converting data to JSON", slog.String("contentType", contentType),
			slog.Int("bytes", len(body)), slog.String("digest", redact.Digest(string(body))))

		dat, err := yaml.YAMLToJSON(body)
		if err != nil {
			response.BadRequest(wri, fmt.Errorf("failed to encode JSON: %w", err))
			return
		}

		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(http.StatusOK)
		wri.Write(dat)

		return
	}

	if toYAML {
		log.Debug("converting data to YAML", slog.String("contentType", contentType),
			slog.Int("bytes", len(body)), slog.String("digest", redact.Digest(string(body))))

		dat, err := yaml.JSONToYAML(body)
		if err != nil {
			response.BadRequest(wri, fmt.Errorf("failed to convert JSON to YAML: %w", err))
			return
		}

		wri.Header().Set("Content-Type", "application/x-yaml")
		wri.WriteHeader(http.StatusOK)
		wri.Write(dat)
		return
	}

	response.NotAcceptable(wri,
		fmt.Errorf("unsupported content type '%s' use 'application/json' or 'application/x-yaml'", contentType))
}
