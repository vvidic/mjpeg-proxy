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
	"fmt"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Subscriber struct {
	RemoteAddr   string
	ChunkChannel chan []byte
}

type PubSubConfig struct {
	ClientHeader string
	StopDelay    time.Duration
}

type PubSub struct {
	id          string
	config      PubSubConfig
	chunker     *Chunker
	pubChan     chan []byte
	subChan     chan *Subscriber
	unsubChan   chan *Subscriber
	stopChan    chan struct{}
	doneChan    chan struct{}
	stopOnce    sync.Once
	chunkerWg   sync.WaitGroup
	subscribers map[*Subscriber]struct{}
	stopTimer   *time.Timer
}

func NewSubscriber(client string) *Subscriber {
	sub := new(Subscriber)

	sub.RemoteAddr = client
	sub.ChunkChannel = make(chan []byte, 1)

	return sub
}

func NewPubSub(id string, chunker *Chunker, config PubSubConfig) *PubSub {
	pubSub := new(PubSub)

	pubSub.id = id
	pubSub.config = config
	pubSub.chunker = chunker
	pubSub.subChan = make(chan *Subscriber)
	pubSub.unsubChan = make(chan *Subscriber)
	pubSub.stopChan = make(chan struct{})
	pubSub.doneChan = make(chan struct{})
	pubSub.subscribers = make(map[*Subscriber]struct{})
	pubSub.stopTimer = time.NewTimer(0)
	<-pubSub.stopTimer.C

	return pubSub
}

func (pubSub *PubSub) Start() {
	go pubSub.loop()
}

func (pubSub *PubSub) Stop() {
	pubSub.stopOnce.Do(func() {
		close(pubSub.stopChan)
	})
	<-pubSub.doneChan
}

func (pubSub *PubSub) Subscribe(s *Subscriber) bool {
	select {
	case pubSub.subChan <- s:
		return true
	case <-pubSub.stopChan:
		return false
	}
}

func (pubSub *PubSub) Unsubscribe(s *Subscriber) {
	select {
	case pubSub.unsubChan <- s:
	case <-pubSub.stopChan:
	}
}

func (pubSub *PubSub) loop() {
	defer close(pubSub.doneChan)
	for {
		select {
		case data, ok := <-pubSub.pubChan:
			if ok {
				pubSub.doPublish(data)
			} else {
				pubSub.stopChunker()
				pubSub.stopSubscribers()
			}

		case sub := <-pubSub.subChan:
			pubSub.doSubscribe(sub)

		case sub := <-pubSub.unsubChan:
			pubSub.doUnsubscribe(sub)

		case <-pubSub.stopTimer.C:
			if len(pubSub.subscribers) == 0 {
				pubSub.stopChunker()
			}

		case <-pubSub.stopChan:
			if !pubSub.stopTimer.Stop() {
				select {
				case <-pubSub.stopTimer.C:
				default:
				}
			}
			pubSub.stopChunker()
			pubSub.stopSubscribers()
			pubSub.chunkerWg.Wait()
			return
		}
	}
}

func (pubSub *PubSub) doPublish(data []byte) {
	for s := range pubSub.subscribers {
		select {
		case s.ChunkChannel <- data: // buffer was empty
		default: // buffer full: drop stale frame and keep latest
			select {
			case <-s.ChunkChannel:
			default:
			}
			select {
			case s.ChunkChannel <- data:
			default:
			}
		}
	}
}

func (pubSub *PubSub) doSubscribe(s *Subscriber) {
	pubSub.subscribers[s] = struct{}{}

	slog.Info("added subscriber", "pubsub", pubSub.id, "remote", s.RemoteAddr, "total", len(pubSub.subscribers))
	if pubSub.pubChan == nil {
		if err := pubSub.startChunker(); err != nil {
			slog.Error("failed to start chunker", "pubsub", pubSub.id, "err", err)
			pubSub.stopSubscribers()
		}
	}
}

func (pubSub *PubSub) stopSubscribers() {
	for s := range pubSub.subscribers {
		close(s.ChunkChannel)
		pubSub.doUnsubscribe(s)
	}
}

func (pubSub *PubSub) doUnsubscribe(s *Subscriber) {
	if _, exists := pubSub.subscribers[s]; !exists {
		return // already unsubscribed if chunker failed
	}

	delete(pubSub.subscribers, s)

	slog.Info("removed subscriber", "pubsub", pubSub.id, "remote", s.RemoteAddr, "total", len(pubSub.subscribers))

	if len(pubSub.subscribers) == 0 {
		if !pubSub.stopTimer.Stop() {
			select {
			case <-pubSub.stopTimer.C:
			default:
			}
		}
		pubSub.stopTimer.Reset(pubSub.config.StopDelay)
	}
}

func (pubSub *PubSub) startChunker() error {
	if pubSub.chunker.Started() {
		return nil
	}

	err := pubSub.chunker.Connect()
	if err != nil {
		return err
	}

	pubChan := make(chan []byte)
	pubSub.pubChan = pubChan
	pubSub.chunkerWg.Add(1)
	go func() {
		defer pubSub.chunkerWg.Done()
		pubSub.chunker.Start(pubChan)
	}()

	return nil
}

func (pubSub *PubSub) stopChunker() {
	if pubSub.pubChan != nil {
		pubSub.chunker.Stop()
	}

	pubSub.chunkerWg.Wait()
	pubSub.pubChan = nil
}

func (pubSub *PubSub) clientAddress(r *http.Request) string {
	client := r.RemoteAddr

	if pubSub.config.ClientHeader != "" {
		header := r.Header.Get(pubSub.config.ClientHeader)
		hosts := strings.Split(header, ",")
		if hosts[0] != "" {
			client = hosts[0]
		}
	}

	return client
}

func parseSendInterval(fps string) time.Duration {
	f, err := strconv.ParseFloat(fps, 64)
	if err != nil {
		return 0
	}

	return time.Duration(1000.0/f) * time.Millisecond
}

func (pubSub *PubSub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", fmt.Sprintf("%s, %s", http.MethodGet, http.MethodHead))
		http.Error(w, fmt.Sprintf("HTTP method %s not supported", r.Method), http.StatusMethodNotAllowed)
		return
	}

	// allow client to lower the frame rate
	err := r.ParseForm()
	if err != nil {
		http.Error(w, "Invalid query", http.StatusBadRequest)
		return
	}
	sendInterval := parseSendInterval(r.FormValue("fps"))

	// prepare response for flushing
	flusher, ok := w.(http.Flusher)
	if !ok {
		slog.Error("client could not be flushed", "server", pubSub.id, "remote", r.RemoteAddr)
		return
	}

	// subscribe to new chunks
	sub := NewSubscriber(pubSub.clientAddress(r))
	if !pubSub.Subscribe(sub) {
		http.Error(w, "Server shutting down", http.StatusServiceUnavailable)
		return
	}
	defer pubSub.Unsubscribe(sub)

	mw := multipart.NewWriter(w)
	contentType := fmt.Sprintf("multipart/x-mixed-replace; boundary=%s", mw.Boundary())

	mimeHeader := make(textproto.MIMEHeader)
	mimeHeader.Set("Content-Type", "image/jpeg")

	var data []byte
	var chunkOk, headersSent bool
	var lastSendTime time.Time

LOOP:
	for {
		// wait for next chunk
		select {
		case data, chunkOk = <-sub.ChunkChannel:
			if !chunkOk {
				break LOOP
			}
		case <-r.Context().Done():
			break LOOP
		}

		// send HTTP header before first chunk
		if !headersSent {
			header := w.Header()
			header.Add("Content-Type", contentType)
			w.WriteHeader(http.StatusOK)
			headersSent = true
		} else if sendInterval > 0 && time.Now().Sub(lastSendTime) < sendInterval {
			continue // skip this chunk
		}

		lastSendTime = time.Now()
		mimeHeader.Set("Content-Length", fmt.Sprintf("%d", len(data)))
		part, err := mw.CreatePart(mimeHeader)
		if err != nil {
			slog.Error("part create failed", "server", pubSub.id, "err", err)
			return
		}

		// send image to client
		_, err = part.Write(data)
		if err != nil {
			slog.Error("part write failed", "server", pubSub.id, "err", err)
			return
		}

		flusher.Flush()
	}

	if !headersSent && !chunkOk {
		slog.Error("stream failed", "server", pubSub.id)
		http.Error(w, "Stream failed", http.StatusServiceUnavailable)
		return
	}

	err = mw.Close()
	if err != nil {
		slog.Error("mime close failed", "server", pubSub.id, "err", err)
	}
}
