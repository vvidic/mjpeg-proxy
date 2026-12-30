/*
 * mjpeg-proxy -- Republish a MJPEG HTTP image stream using a server in Go
 *
 * Copyright (C) 2015-2020, Valentin Vidic
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package main

import (
	"crypto/md5"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"strings"
)

func digestAuthRequested(resp *http.Response) bool {
	return resp.StatusCode == http.StatusUnauthorized &&
		strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Digest ")
}

func parseDigestChallenge(header string) (map[string]string, error) {
	if !strings.HasPrefix(header, "Digest ") {
		return nil, fmt.Errorf("invalid digest challenge scheme")
	}

	s := strings.TrimPrefix(header, "Digest ")
	params := make(map[string]string)
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) {
			break
		}
		if s[i] == ',' {
			i++
			continue
		}

		keyStart := i
		for i < len(s) && s[i] != '=' && s[i] != ',' && s[i] != ' ' && s[i] != '\t' && s[i] != '"' {
			i++
		}
		key := s[keyStart:i]
		if key == "" {
			return nil, fmt.Errorf("invalid digest challenge: empty parameter name")
		}

		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) || s[i] != '=' {
			return nil, fmt.Errorf("invalid digest challenge: missing '=' for parameter %q", key)
		}
		i++ // consume '='

		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) {
			return nil, fmt.Errorf("invalid digest challenge: missing value for parameter %q", key)
		}

		var val string
		if s[i] == '"' {
			i++ // consume opening quote
			var b strings.Builder
			closed := false
			for i < len(s) {
				if s[i] == '\\' {
					i++
					if i >= len(s) {
						return nil, fmt.Errorf("invalid digest challenge: dangling escape in parameter %q", key)
					}
					b.WriteByte(s[i])
					i++
					continue
				}
				if s[i] == '"' {
					i++ // consume closing quote
					closed = true
					break
				}
				b.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("invalid digest challenge: unterminated quoted string for parameter %q", key)
			}
			val = b.String()
		} else {
			valStart := i
			for i < len(s) && s[i] != ',' && s[i] != ' ' && s[i] != '\t' && s[i] != '"' {
				i++
			}
			val = s[valStart:i]
			if val == "" {
				return nil, fmt.Errorf("invalid digest challenge: empty value for parameter %q", key)
			}
		}

		params[strings.ToLower(key)] = val

		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i < len(s) {
			if s[i] != ',' {
				return nil, fmt.Errorf("invalid digest challenge: expected ',' after parameter %q", key)
			}
			i++ // consume ','
		}
	}

	if len(params) == 0 {
		return nil, fmt.Errorf("invalid digest challenge: no parameters")
	}

	return params, nil
}

func digestAuthBuild(username, password, uri string, resp *http.Response) (string, error) {
	authMap, err := parseDigestChallenge(resp.Header.Get("WWW-Authenticate"))
	if err != nil {
		return "", err
	}

	if _, ok := authMap["realm"]; !ok {
		return "", fmt.Errorf("invalid digest challenge: missing realm")
	}
	if authMap["nonce"] == "" {
		return "", fmt.Errorf("invalid digest challenge: missing nonce")
	}

	authQop := false
	if qopVal, ok := authMap["qop"]; ok {
		for _, qop := range strings.Split(qopVal, ",") {
			if strings.TrimSpace(qop) == "auth" {
				authQop = true
				break
			}
		}
	}

	a1 := fmt.Sprintf("%s:%s:%s", username, authMap["realm"], password)
	h1 := md5.New()
	io.WriteString(h1, a1)
	h1hex := fmt.Sprintf("%x", h1.Sum(nil))

	a2 := fmt.Sprintf("%s:%s", "GET", uri)
	h2 := md5.New()
	io.WriteString(h2, a2)
	h2hex := fmt.Sprintf("%x", h2.Sum(nil))

	b := make([]byte, 8)
	rand.Read(b)
	cnonce := fmt.Sprintf("%x", b)
	nc := fmt.Sprintf("%08x", 1)

	a := fmt.Sprintf("%s:%s:", h1hex, authMap["nonce"])
	if authQop {
		a += fmt.Sprintf("%s:%s:%s:", nc, cnonce, "auth")
	}
	a += h2hex
	h := md5.New()
	io.WriteString(h, a)
	response := fmt.Sprintf("%x", h.Sum(nil))

	result := fmt.Sprintf(`username="%s", realm="%s", nonce="%s", response="%s", uri="%s"`,
		username, authMap["realm"], authMap["nonce"], response, uri)

	if authQop {
		result += fmt.Sprintf(`, nc=%s, cnonce="%s", qop=%s, algorithm=%s`,
			nc, cnonce, "auth", "MD5")
	}

	if opaque, found := authMap["opaque"]; found {
		result += fmt.Sprintf(`, opaque="%s"`, opaque)
	}

	return result, nil
}
