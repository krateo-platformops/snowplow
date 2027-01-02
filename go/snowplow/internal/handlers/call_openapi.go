package handlers

// The OpenAPI operations of the write verbs of /call and of /call/dry-run
// (#1831). One handler serves several verbs (callHandler.ServeHTTP). swag reads
// an operation from the comment of a function and gives every @Router of one
// comment the same operation id, and a client generator needs a different id
// for each operation. So each verb has a blank function that only carries its
// annotations. TestIssue1831_I checks that the ids are unique.

// @Summary Create an object as the caller
// @Description Sends the request body to the Kubernetes API as a create of the object addressed by the query, with the caller's credentials. Nothing is resolved: a RESTAction or Widget is written as the object it is. The answer is the apiserver's, status code included (a 403 stays a 403), so codes that are not listed below are possible. When snowplow has no usable answer from it, the code is snowplow's own: 406, 500, 502 or 504; the write may then have happened.
// @Description `dryRun` is refused here (400): a dry run goes to /call/dry-run. A misspelled dryRun or fieldValidation key is a 400 naming the right one. The `X-Krateo-Provenance` header is read into the write's audit record (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-provenance.md).
// @Tags call
// @ID callPost
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  false "Object name: required, except for a cluster-scoped object (the apiserver takes metadata.name from the body)"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The object to create"
// @Produce json
// @Success 200 {object} map[string]any "The object the apiserver returned (snowplow answers 200 for any apiserver success)"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [post]
func _() {}

// @Summary Replace an object as the caller
// @Description Sends the request body to the Kubernetes API as a replace of the object addressed by the query, with the caller's credentials. Nothing is resolved: a RESTAction or Widget is written as the object it is. The answer is the apiserver's, status code included (a 403 stays a 403), so codes that are not listed below are possible. When snowplow has no usable answer from it, the code is snowplow's own: 406, 500, 502 or 504; the write may then have happened.
// @Description `dryRun` is refused here (400): a dry run goes to /call/dry-run. A misspelled dryRun or fieldValidation key is a 400 naming the right one. The `X-Krateo-Provenance` header is read into the write's audit record (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-provenance.md).
// @Tags call
// @ID callPut
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The whole object"
// @Produce json
// @Success 200 {object} map[string]any "The object the apiserver returned (snowplow answers 200 for any apiserver success)"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [put]
func _() {}

// @Summary Patch an object as the caller
// @Description Sends the request body to the Kubernetes API as a patch of the object addressed by the query, with the caller's credentials. Nothing is resolved: a RESTAction or Widget is written as the object it is. The answer is the apiserver's, status code included (a 403 stays a 403), so codes that are not listed below are possible. When snowplow has no usable answer from it, the code is snowplow's own: 406, 500, 502 or 504; the write may then have happened.
// @Description `dryRun` is refused here (400): a dry run goes to /call/dry-run. A misspelled dryRun or fieldValidation key is a 400 naming the right one. The `X-Krateo-Provenance` header is read into the write's audit record (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-provenance.md).
// @Description Send the Content-Type of the patch's format. Without the header snowplow sends application/json, which the Kubernetes API refuses for a patch (415).
// @Tags call
// @ID callPatch
// @Security Bearer
// @Accept application/merge-patch+json,application/json-patch+json,application/strategic-merge-patch+json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The patch, in the format Content-Type names"
// @Produce json
// @Success 200 {object} map[string]any "The object the apiserver returned (snowplow answers 200 for any apiserver success)"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 415 {object} response.Status "the apiserver does not take this Content-Type for a patch"
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [patch]
func _() {}

// @Summary Delete an object as the caller
// @Description Deletes the object addressed by the query through the Kubernetes API, with the caller's credentials. It takes no body. The answer is the apiserver's, status code included (a 403 stays a 403), so codes that are not listed below are possible. When snowplow has no usable answer from it, the code is snowplow's own: 406, 500, 502 or 504; the write may then have happened.
// @Description `dryRun` is refused here (400); a delete has no dry run. The `X-Krateo-Provenance` header is read into the write's audit record (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-provenance.md).
// @Tags call
// @ID callDelete
// @Security Bearer
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale"
// @Produce json
// @Success 200 {object} map[string]any "What the apiserver returned: the deleted object or a Status"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [delete]
func _() {}

// @Summary Dry-run: create an object as the caller
// @Description POST /call with dryRun=All sent to the Kubernetes API: it validates and admits the request and persists nothing. The answer is the object as it would be. A missing X-Snowplow-Dry-Run echo means the write was not a dry run. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Tags call
// @ID callDryRunPost
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  false "Object name: required, except for a cluster-scoped object (the apiserver takes metadata.name from the body)"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The object to create"
// @Produce json
// @Success 200 {object} map[string]any "The object as the apiserver would store it"
// @Header  200 {string} X-Snowplow-Dry-Run "All"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call/dry-run [post]
func _() {}

// @Summary Dry-run: replace an object as the caller
// @Description PUT /call with dryRun=All sent to the Kubernetes API: it validates and admits the request and persists nothing. The answer is the object as it would be. A missing X-Snowplow-Dry-Run echo means the write was not a dry run. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Tags call
// @ID callDryRunPut
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The whole object"
// @Produce json
// @Success 200 {object} map[string]any "The object as the apiserver would store it"
// @Header  200 {string} X-Snowplow-Dry-Run "All"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call/dry-run [put]
func _() {}

// @Summary Dry-run: patch an object as the caller
// @Description PATCH /call with dryRun=All sent to the Kubernetes API: it validates and admits the request and persists nothing. The answer is the object as it would be. A missing X-Snowplow-Dry-Run echo means the write was not a dry run. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Description Send the Content-Type of the patch's format. Without the header snowplow sends application/json, which the Kubernetes API refuses for a patch (415).
// @Tags call
// @ID callDryRunPatch
// @Security Bearer
// @Accept application/merge-patch+json,application/json-patch+json,application/strategic-merge-patch+json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The patch, in the format Content-Type names"
// @Produce json
// @Success 200 {object} map[string]any "The object as the apiserver would store it"
// @Header  200 {string} X-Snowplow-Dry-Run "All"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 406 {object} response.Status "the apiserver accepted the request, but its answer is not JSON"
// @Failure 409 {object} response.Status
// @Failure 415 {object} response.Status "the apiserver does not take this Content-Type for a patch"
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call/dry-run [patch]
func _() {}
