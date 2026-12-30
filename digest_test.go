package main

import (
	"net/http"
	"strings"
	"testing"
)

func makeDigestResponse(header string) *http.Response {
	h := make(http.Header)
	h.Set("WWW-Authenticate", header)
	return &http.Response{
		StatusCode: http.StatusUnauthorized,
		Header:     h,
	}
}

func TestParseDigestChallengeValid(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   map[string]string
	}{
		{
			name:   "basic realm and nonce",
			header: `Digest realm="Camera", nonce="abc123"`,
			want: map[string]string{
				"realm": "Camera",
				"nonce": "abc123",
			},
		},
		{
			name:   "quoted commas in realm and qop",
			header: `Digest realm="Cam, Floor 1", nonce="abc123", qop="auth-int, auth", opaque="xyz"`,
			want: map[string]string{
				"realm":  "Cam, Floor 1",
				"nonce":  "abc123",
				"qop":    "auth-int, auth",
				"opaque": "xyz",
			},
		},
		{
			name:   "escaped quotes in realm",
			header: `Digest realm="Cam \"A\" \\ 1", nonce="n1"`,
			want: map[string]string{
				"realm": `Cam "A" \ 1`,
				"nonce": "n1",
			},
		},
		{
			name:   "unquoted token values and mixed case keys",
			header: `Digest Realm="Test", NONCE=12345, qop=auth`,
			want: map[string]string{
				"realm": "Test",
				"nonce": "12345",
				"qop":   "auth",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseDigestChallenge(tc.header)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d params (%v), want %d (%v)", len(got), got, len(tc.want), tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Errorf("param %q: got %q, want %q", k, got[k], v)
				}
			}
		})
	}
}

func TestParseDigestChallengeMalformed(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "wrong scheme", header: `Basic realm="Camera"`},
		{name: "empty digest header", header: `Digest `},
		{name: "token without equals", header: `Digest bogus`},
		{name: "valid followed by token without equals", header: `Digest realm="Camera", bogus`},
		{name: "empty key", header: `Digest =value`},
		{name: "missing value", header: `Digest realm=`},
		{name: "unterminated quote", header: `Digest realm="Camera`},
		{name: "dangling escape", header: `Digest realm="Camera\`},
		{name: "trailing garbage after quoted value", header: `Digest realm="Camera"extra`},
		{name: "trailing garbage after unquoted value", header: `Digest realm=Camera"extra"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseDigestChallenge(tc.header); err == nil {
				t.Fatalf("expected error for %q, got nil", tc.header)
			}
		})
	}
}

func TestDigestAuthBuild(t *testing.T) {
	resp := makeDigestResponse(`Digest realm="Cam, Floor 1", nonce="abc123", qop="auth-int, auth", opaque="op1"`)
	auth, err := digestAuthBuild("user", "pass", "/stream.mjpg", resp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, want := range []string{
		`username="user"`,
		`realm="Cam, Floor 1"`,
		`nonce="abc123"`,
		`uri="/stream.mjpg"`,
		`qop=auth`,
		`opaque="op1"`,
	} {
		if !strings.Contains(auth, want) {
			t.Errorf("auth header %q missing %q", auth, want)
		}
	}
}

func TestDigestAuthBuildErrors(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "no equals sign", header: `Digest malformed`},
		{name: "missing realm", header: `Digest nonce="abc123"`},
		{name: "missing nonce", header: `Digest realm="Camera"`},
		{name: "empty nonce", header: `Digest realm="Camera", nonce=""`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := makeDigestResponse(tc.header)
			if _, err := digestAuthBuild("user", "pass", "/stream.mjpg", resp); err == nil {
				t.Fatalf("expected error for %q, got nil", tc.header)
			}
		})
	}
}
