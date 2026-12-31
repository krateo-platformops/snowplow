package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jqutil"
	"github.com/krateo-platformops/snowplow/internal/redact"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

const (
	MaxBodySize = 1 * 1024 * 1024 // 1MB
)

// @Summary     Evaluate a JQ query against JSON input
// @Description This endpoint accepts a JSON body containing a JQ `query` and some `data`.
// @Description It evaluates the query against the data and returns the result as formatted JSON.
// @Description The query and the data must be valid: a body that is not JSON, or a query that fails, is 500.
// @Description Needs a token, and never serves the public identity.
// @Tags        jq
// @ID          jq
// @Accept      json
// @Produce     json
// @Param       body  body   jqin  true  "Input payload containing JQ query and JSON data"
// @Success     200   {object}  any    "Successfully evaluated JQ query"
// @Failure 401 {object} response.Status
// @Failure 406 {object} response.Status "the Content-Type is not application/json"
// @Failure 500 {object} response.Status "the body is not JSON, or the query cannot be evaluated"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Security    Bearer
// @Router      /jq [post]
func JQ() http.HandlerFunc {
	return func(wri http.ResponseWriter, req *http.Request) {

		if req.Method != http.MethodPost {
			response.MethodNotAllowed(wri, errors.New("only POST method is allowed"))
			return
		}

		log := xcontext.Logger(req.Context())

		_, err := xcontext.UserConfig(req.Context())
		if err != nil {
			log.ErrorContext(req.Context(), "unable to get user endpoint", redact.UpstreamErr(err))
			response.Unauthorized(wri, err)
			return
		}

		contentType := req.Header.Get("Content-Type")
		if !strings.Contains(contentType, "application/json") {
			err := fmt.Errorf("unsupported content type '%s' use 'application/json'", contentType)
			log.ErrorContext(req.Context(), "unsupported content type", redact.UpstreamErr(err))
			response.NotAcceptable(wri, err)
			return
		}

		in := &jqin{}
		dec := json.NewDecoder(io.LimitReader(req.Body, MaxBodySize))
		err = dec.Decode(in)
		if err != nil {
			log.ErrorContext(req.Context(), "unable to decode JSON body", redact.UpstreamErr(err))
			response.InternalError(wri, err)
			return
		}

		res, err := jqsupport.Eval(req.Context(), jqsupport.EvalOptions{
			Query:        in.Query,
			Data:         in.Data,
			ModuleLoader: jqsupport.ModuleLoader(),
		})
		if err != nil {
			log.ErrorContext(req.Context(), "unable to evaluate JQ query", redact.UpstreamErr(jqsupport.SanitizeError(err)))
			response.InternalError(wri, err)
			return
		}

		val := jqutil.InferType(res)

		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(http.StatusOK)
		enc := json.NewEncoder(wri)
		enc.SetIndent("", "  ")
		enc.Encode(&val)
	}
}

type jqin struct {
	Query string `json:"query"`
	Data  any    `json:"data"`
}
