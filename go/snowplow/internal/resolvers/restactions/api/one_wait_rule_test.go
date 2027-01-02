package api

// one_wait_rule_test.go: which failed LISTs say that a type can't be read.

import (
	"errors"
	"fmt"
	"io"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestOneWaitRule_WhatAFailedListSays(t *testing.T) {
	for code, want := range map[int32]bool{
		400: false, 401: false, 403: false, 410: false, 422: false,
		404: true, 429: true, 500: true, 503: true, 504: true,
	} {
		err := fmt.Errorf("page 1: %w", &apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Code: code}})
		if got := typeUnreadable(err); got != want {
			t.Errorf("RED: %d: the type can't be read = %v, want %v", code, got, want)
		}
	}
	for _, err := range []error{io.ErrUnexpectedEOF, errors.New("connection refused")} {
		if !typeUnreadable(err) {
			t.Errorf("RED: %v: the type can't be read = false, want true", err)
		}
	}
}
