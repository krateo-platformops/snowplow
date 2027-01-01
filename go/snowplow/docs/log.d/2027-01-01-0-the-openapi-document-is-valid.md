## 2027-01-01: the OpenAPI document at `/swagger/doc.json` is valid

The document snowplow serves said `"host": ""`. OpenAPI 2.0 allows a document to leave the host out, but not to leave it empty, so tools that check the document before they read it, `openapi-spec-validator` among them, refused it. snowplow now serves `go/snowplow/docs/swagger.json` as it is generated. That file has no `host`, and a client then uses the address it read the document from, so the document fits every install. An empty list `schemes` is gone too. Nothing else in the document changed, and it still requires a sign-in.

The second generated copy, `docs/docs.go`, is no longer needed and is gone. A test reads the document through the sign-in, as a client does, and checks it against the schema of OpenAPI 2.0.
