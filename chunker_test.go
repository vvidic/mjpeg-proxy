package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestConnectCancelsContextOnFailedReconnect(t *testing.T) {
	u, err := parseSourceURL("http://example.com/stream")
	if err != nil {
		t.Fatalf("parseSourceURL: %v", err)
	}

	attempt := 0
	var failedCtx context.Context
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempt++
			if attempt == 1 {
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     http.Header{"Content-Type": {"multipart/x-mixed-replace; boundary=frame"}},
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}
			failedCtx = r.Context()
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Status:     "500 Internal Server Error",
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		}),
	}

	ch, err := NewChunker("/cam", ChunkerConfig{Source: u, Client: client})
	if err != nil {
		t.Fatalf("NewChunker: %v", err)
	}

	if err := ch.Connect(); err != nil {
		t.Fatalf("initial Connect failed: %v", err)
	}
	ch.Stop()

	if err := ch.Connect(); err == nil {
		t.Fatal("expected reconnect Connect to fail")
	}
	if failedCtx == nil {
		t.Fatal("expected second request context to be captured")
	}
	select {
	case <-failedCtx.Done():
	default:
		t.Fatal("expected request context to be canceled on failed reconnect")
	}
}
