// Package crdopenapi: the browser build leaves the API server's code out (build.go).
package crdopenapi

import "errors"

// Document reports errors.ErrUnsupported: the document is asked of the API server.
func Document([][]byte, string) ([]byte, error) { return nil, errors.ErrUnsupported }
