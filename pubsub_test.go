package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestReconnectDataRace(t *testing.T) {
	var connNum atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := connNum.Add(1)
		w.Header().Set("Content-Type", "multipart/x-mixed-replace; boundary=frame")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for i := 0; i < 5; i++ {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			fmt.Fprintf(w, "--frame\r\nContent-Type: image/jpeg\r\n\r\nJPG%d-%d\r\n", n, i)
			flusher.Flush()
			time.Sleep(time.Millisecond)
		}
	}))
	defer srv.Close()

	u, err := parseSourceURL(srv.URL)
	if err != nil {
		t.Fatalf("parseSourceURL: %v", err)
	}
	ch, err := NewChunker("/cam", ChunkerConfig{Source: u, FrameTimeout: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewChunker: %v", err)
	}
	ps := NewPubSub("/cam", ch, PubSubConfig{StopDelay: time.Millisecond})
	ps.Start()
	defer ps.Stop()

	for i := 0; i < 20; i++ {
		sub := NewSubscriber("127.0.0.1:1234")
		if !ps.Subscribe(sub) {
			t.Fatalf("Subscribe failed on iteration %d", i)
		}
		if _, ok := <-sub.ChunkChannel; !ok {
			t.Fatalf("ChunkChannel closed prematurely on iteration %d", i)
		}
		ps.Unsubscribe(sub)
		time.Sleep(1500 * time.Microsecond)
	}
}
