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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"
)

type configSource struct {
	Source    string
	sourceURL *url.URL
	Username  string
	Password  string
	Digest    bool
	Path      string
	Rate      float64
}

func startSource(mux *http.ServeMux, proxyUrl string, chunkerConfig ChunkerConfig, pubSubConfig PubSubConfig) (*PubSub, error) {
	chunker, err := NewChunker(proxyUrl, chunkerConfig)
	if err != nil {
		return nil, fmt.Errorf("chunker[%s]: create failed: %s", proxyUrl, err)
	}
	pubSub := NewPubSub(proxyUrl, chunker, pubSubConfig)
	pubSub.Start()

	slog.Info("serving", "chunker", proxyUrl, "source", chunkerConfig.Source)
	mux.Handle(proxyUrl, pubSub)

	return pubSub, nil
}

func loadConfig(filename string) ([]configSource, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer func() {
		err := file.Close()
		if err != nil {
			slog.Error("file close failed", "config", file.Name(), "err", err)
		}
	}()

	sources := make([]configSource, 0)
	dec := json.NewDecoder(file)
	err = dec.Decode(&sources)
	if err != nil && err != io.EOF {
		return nil, err
	}

	exists := make(map[string]bool)
	for i := range sources {
		conf := &sources[i]
		if !strings.HasPrefix(conf.Path, "/") {
			return nil, fmt.Errorf("invalid proxy path: %s", conf.Path)
		}
		if exists[conf.Path] {
			return nil, fmt.Errorf("duplicate proxy path: %s", conf.Path)
		}
		sourceUrl, err := parseSourceURL(conf.Source)
		if err != nil {
			return nil, fmt.Errorf("invalid source uri for %s: %w", conf.Path, err)
		}
		conf.sourceURL = sourceUrl
		exists[conf.Path] = true
	}

	return sources, nil
}

func startSources(mux *http.ServeMux, sources []configSource, frameTimeout time.Duration, pubSubConfig PubSubConfig) ([]*PubSub, error) {
	pubSubs := make([]*PubSub, 0, len(sources))
	for _, conf := range sources {
		chunkerConfig := ChunkerConfig{
			Source:       conf.sourceURL,
			Username:     conf.Username,
			Password:     conf.Password,
			Digest:       conf.Digest,
			Rate:         conf.Rate,
			FrameTimeout: frameTimeout,
		}
		pubSub, err := startSource(mux, conf.Path, chunkerConfig, pubSubConfig)
		if err != nil {
			for _, ps := range pubSubs {
				ps.Stop()
			}
			return nil, err
		}
		pubSubs = append(pubSubs, pubSub)
	}

	return pubSubs, nil
}

func connStateEvent(tcpSendBuffer int) func(net.Conn, http.ConnState) {
	return func(conn net.Conn, event http.ConnState) {
		if event == http.StateActive && tcpSendBuffer > 0 {
			switch c := conn.(type) {
			case *net.TCPConn:
				c.SetWriteBuffer(tcpSendBuffer)
			case *net.UnixConn:
				c.SetWriteBuffer(tcpSendBuffer)
			}
		}
	}
}

func unixListen(path string) (net.Listener, error) {
	fi, err := os.Stat(path)
	if !os.IsNotExist(err) && fi.Mode()&os.ModeSocket != 0 {
		os.Remove(path)
	}

	return net.Listen("unix", path)
}

func listenAndServe(ctx context.Context, addr string, handler http.Handler, tcpSendBuffer int, shutdownTimeout time.Duration, shutdown func()) error {
	var listener net.Listener
	var socketPath string
	var err error

	if strings.HasPrefix(addr, "unix:") {
		socketPath = strings.TrimPrefix(addr, "unix:")
		listener, err = unixListen(socketPath)
	} else {
		listener, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return err
	}
	if socketPath != "" {
		defer func() {
			if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				slog.Error("socket remove failed", "path", socketPath, "err", err)
			}
		}()
	}

	slog.Info("starting", "server", addr)
	server := &http.Server{
		Handler:   handler,
		ConnState: connStateEvent(tcpSendBuffer),
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(listener)
	}()

	select {
	case err = <-errCh:
		if shutdown != nil {
			shutdown()
		}
		return err
	case <-ctx.Done():
		slog.Info("shutting down", "server", addr)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		shutdownErr := make(chan error, 1)
		go func() {
			shutdownErr <- server.Shutdown(shutdownCtx)
		}()

		if shutdown != nil {
			shutdown()
		}

		err = <-shutdownErr
		if serveErr := <-errCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		return err
	}
}

func main() {
	source := flag.String("source", "http://example.com/img.mjpg", "source uri")
	username := flag.String("username", "", "source uri username")
	password := flag.String("password", "", "source uri password")
	digest := flag.Bool("digest", false, "source uri uses digest authentication")
	sources := flag.String("sources", "", "JSON configuration file to load sources from")
	bind := flag.String("bind", ":8080", "proxy bind address")
	path := flag.String("path", "/", "proxy serving path")
	rate := flag.Float64("rate", 0, "limit output frame rate")
	maxprocs := flag.Int("maxprocs", 0, "limit number of CPUs used")
	frameTimeout := flag.Duration("frametimeout", 60*time.Second, "limit waiting for next frame")
	stopDelay := flag.Duration("stopduration", 60*time.Second, "follow source after last client")
	shutdownTimeout := flag.Duration("shutdowntimeout", 5*time.Second, "limit waiting for graceful shutdown")
	tcpSendBuffer := flag.Int("sendbuffer", 4096, "limit buffering of frames")
	clientHeader := flag.String("clientheader", "", "request header with client address")
	flag.Parse()

	if *maxprocs > 0 {
		runtime.GOMAXPROCS(*maxprocs)
	}

	mux := http.NewServeMux()
	pubSubConfig := PubSubConfig{
		ClientHeader: *clientHeader,
		StopDelay:    *stopDelay,
	}

	var pubSubs []*PubSub
	var err error
	if *sources != "" {
		var configSources []configSource
		configSources, err = loadConfig(*sources)
		if err == nil {
			pubSubs, err = startSources(mux, configSources, *frameTimeout, pubSubConfig)
		}
	} else {
		var sourceUrl *url.URL
		sourceUrl, err = parseSourceURL(*source)
		if err == nil {
			chunkerConfig := ChunkerConfig{
				Source:       sourceUrl,
				Username:     *username,
				Password:     *password,
				Digest:       *digest,
				Rate:         *rate,
				FrameTimeout: *frameTimeout,
			}
			var pubSub *PubSub
			pubSub, err = startSource(mux, *path, chunkerConfig, pubSubConfig)
			if err == nil {
				pubSubs = []*PubSub{pubSub}
			}
		}
	}
	if err != nil {
		slog.Error("config error", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown := func() {
		for _, ps := range pubSubs {
			ps.Stop()
		}
	}

	err = listenAndServe(ctx, *bind, mux, *tcpSendBuffer, *shutdownTimeout, shutdown)
	if err != nil {
		slog.Error("server error", "err", err)
		os.Exit(1)
	}
}
