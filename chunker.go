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
	"context"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

/* Sample source stream starts like this:

   HTTP/1.1 200 OK
   Content-Type: multipart/x-mixed-replace;boundary=myboundary
   Cache-Control: no-cache
   Pragma: no-cache

   --myboundary
   Content-Type: image/jpeg
   Content-Length: 36291

   JPEG data...
*/

type ChunkerConfig struct {
	Source       *url.URL
	Username     string
	Password     string
	Digest       bool
	Rate         float64
	FrameTimeout time.Duration
	Client       *http.Client
}

type Chunker struct {
	id       string
	config   ChunkerConfig
	resp     *http.Response
	boundary string
	stop     chan struct{}
	cancel   context.CancelFunc
}

func parseSourceURL(source string) (*url.URL, error) {
	sourceUrl, err := url.Parse(source)
	if err != nil {
		return nil, err
	}
	if sourceUrl.Scheme != "http" && sourceUrl.Scheme != "https" {
		return nil, fmt.Errorf("unsupported uri scheme: %s", source)
	}
	if sourceUrl.Host == "" {
		return nil, fmt.Errorf("uri missing host: %s", source)
	}
	return sourceUrl, nil
}

func NewChunker(id string, config ChunkerConfig) (*Chunker, error) {
	if config.Source == nil {
		return nil, fmt.Errorf("missing source uri")
	}

	chunker := new(Chunker)
	chunker.id = id
	chunker.config = config
	if chunker.config.Client == nil {
		chunker.config.Client = &http.Client{}
	}

	return chunker, nil
}

func (chunker *Chunker) basicAuthEnabled() bool {
	return chunker.config.Username != "" && chunker.config.Password != "" && !chunker.config.Digest
}

func (chunker *Chunker) digestAuthEnabled() bool {
	return chunker.config.Username != "" && chunker.config.Password != "" && chunker.config.Digest
}

func (chunker *Chunker) Connect() error {
	slog.Info("connecting", "chunker", chunker.id, "source", chunker.config.Source)

	req, err := http.NewRequest("GET", chunker.config.Source.String(), nil)
	if err != nil {
		return err
	}

	connected := false
	ctx, cancel := context.WithCancel(context.Background())
	req = req.WithContext(ctx)
	chunker.cancel = cancel
	defer func() {
		if !connected {
			cancel()
		}
	}()

	if chunker.basicAuthEnabled() {
		req.SetBasicAuth(chunker.config.Username, chunker.config.Password)
	}

	resp, err := chunker.config.Client.Do(req)
	if err != nil {
		return err
	}

	if chunker.digestAuthEnabled() && digestAuthRequested(resp) {
		io.Copy(ioutil.Discard, resp.Body)
		resp.Body.Close()
		digestAuth, err := digestAuthBuild(chunker.config.Username, chunker.config.Password,
			chunker.config.Source.RequestURI(), resp)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Digest "+digestAuth)
		resp, err = chunker.config.Client.Do(req)
		if err != nil {
			return err
		}
	}

	if resp.StatusCode != http.StatusOK {
		chunker.closeResponse(resp)
		return fmt.Errorf("request failed: %s", resp.Status)
	}

	boundary, err := getBoundary(resp)
	if err != nil {
		chunker.closeResponse(resp)
		return err
	}

	chunker.resp = resp
	chunker.boundary = boundary
	chunker.stop = make(chan struct{})
	connected = true
	return nil
}

func (chunker *Chunker) closeResponse(resp *http.Response) {
	err := resp.Body.Close()
	if err != nil {
		slog.Error("body close failed", "chunker", chunker.id, "err", err)
	}
}

func parseMediaType(contentType string) (string, map[string]string) {
	mediaType := ""
	params := make(map[string]string)
	for i, s := range strings.Split(contentType, ";") {
		part := strings.TrimSpace(s)
		if i == 0 {
			mediaType = part
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		k := kv[0]
		v := ""
		if len(kv) > 1 {
			v = kv[1]
		}
		if len(v) > 1 && v[0] == '"' && v[len(v)-1] == '"' {
			v = v[1 : len(v)-1]
		}
		params[k] = v
	}
	return mediaType, params
}

func getBoundary(resp *http.Response) (string, error) {
	contentType := resp.Header.Get("Content-Type")
	mediaType, params := parseMediaType(contentType)
	if !strings.HasPrefix(mediaType, "multipart/") {
		return "", fmt.Errorf("unexpected media type: %s", contentType)
	}

	boundary := strings.TrimPrefix(params["boundary"], "--")
	if boundary == "" {
		return "", fmt.Errorf("boundary not found: %s", contentType)
	}

	return boundary, nil
}

func (chunker *Chunker) GetHeader() http.Header {
	return chunker.resp.Header
}

func (chunker *Chunker) watcher(timeout time.Duration, counter *int32, stop chan struct{}, cancel context.CancelFunc) {
	ticker := time.NewTicker(timeout)
	defer ticker.Stop()

WatchLoop:
	for {
		select {
		case <-ticker.C:
			framesReceived := atomic.SwapInt32(counter, 0)
			if framesReceived == 0 {
				slog.Warn("frame timeout", "chunker", chunker.id)
				cancel()
				break WatchLoop
			}
		case <-stop:
			break WatchLoop
		}
	}
}

func (chunker *Chunker) Start(pubChan chan []byte) {
	slog.Info("started", "chunker", chunker.id)

	body := chunker.resp.Body
	boundary := chunker.boundary
	stop := chunker.stop
	cancel := chunker.cancel
	defer func() {
		err := body.Close()
		if err != nil {
			slog.Error("body close failed", "chunker", chunker.id, "err", err)
		}
	}()
	defer close(pubChan)

	var failure error
	mr := multipart.NewReader(body, boundary)

	var ticker *time.Ticker
	firstFrame := true
	if chunker.config.Rate > 0 {
		interval := float64(time.Second) / chunker.config.Rate
		ticker = time.NewTicker(time.Duration(interval))
	}

	var frameCounter int32
	if chunker.config.FrameTimeout > 0 {
		go chunker.watcher(chunker.config.FrameTimeout, &frameCounter, stop, cancel)
	}

ChunkLoop:
	for {
		part, err := mr.NextPart()
		atomic.AddInt32(&frameCounter, 1)
		if err == io.EOF {
			break ChunkLoop
		}
		if err != nil {
			failure = err
			break ChunkLoop
		}

		data, err := ioutil.ReadAll(part)
		if err != nil {
			failure = err
			break ChunkLoop
		}

		err = part.Close()
		if err != nil {
			failure = err
			break ChunkLoop
		}

		if len(data) == 0 {
			failure = errors.New("received final chunk of size 0")
			break ChunkLoop
		}

		select { // check for stop
		case <-stop:
			break ChunkLoop
		default:
		}

		if !firstFrame && ticker != nil {
			select {
			case <-ticker.C: // use frame
			default: // skip frame
				continue ChunkLoop
			}
		}

		firstFrame = false
		select {
		case pubChan <- data:
		case <-stop:
			break ChunkLoop
		}
	}

	if ticker != nil {
		ticker.Stop()
	}
	cancel()

	stopped := false
	select {
	case <-stop:
		stopped = true
	default:
	}

	if failure != nil && !stopped {
		slog.Error("failed", "chunker", chunker.id, "err", failure)
	} else {
		slog.Info("stopped", "chunker", chunker.id)
	}
}

func (chunker *Chunker) Stop() {
	slog.Info("stopping", "chunker", chunker.id)
	close(chunker.stop)
	chunker.cancel()
}

func (chunker *Chunker) Started() bool {
	if chunker.stop == nil { // Never started
		return false
	}

	select {
	case <-chunker.stop: // Already stopped
		return false
	default:
		return true // Still running
	}
}
