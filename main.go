package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "start":
		runStart(os.Args[2:])
	case "connect":
		runConnect(os.Args[2:])
	default:
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `sse-server — a Server-Sent Events broadcast server

Unlike WebSocket this is plain HTTP: the server pushes a one-way text stream
to every connected client. No external libraries, no protocol upgrade.

Usage:
  sse-server start   [--port 8080]
  sse-server connect [--url http://localhost:8080/events] [--name alice]

Publish a message (from anywhere, e.g. curl):
  curl -d 'hello' http://localhost:8080/publish`)
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

// hub keeps the set of subscriber channels and fans every published message
// out to all of them. Each SSE connection owns one channel.
type hub struct {
	mu   sync.RWMutex
	subs map[chan string]struct{}
}

func newHub() *hub {
	return &hub{subs: make(map[chan string]struct{})}
}

func (h *hub) subscribe() chan string {
	ch := make(chan string, 16)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	n := len(h.subs)
	h.mu.Unlock()
	log.Printf("subscriber connected (%d online)", n)
	return ch
}

func (h *hub) unsubscribe(ch chan string) {
	h.mu.Lock()
	if _, ok := h.subs[ch]; ok {
		delete(h.subs, ch)
		close(ch)
	}
	n := len(h.subs)
	h.mu.Unlock()
	log.Printf("subscriber disconnected (%d online)", n)
}

func (h *hub) publish(msg string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.subs {
		select {
		case ch <- msg:
		default:
			// Slow subscriber: drop rather than block the whole publish.
		}
	}
}

// serveEvents is the SSE endpoint. It holds the request open forever and
// streams every published message in the text/event-stream format. This is
// the push: the client made one GET and the server keeps pushing.
func (h *hub) serveEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := h.subscribe()
	defer h.unsubscribe(ch)

	// Tell the client how long to wait before reconnecting if dropped.
	fmt.Fprintf(w, "retry: 2000\n\n")
	flusher.Flush()

	// Heartbeat as an SSE comment so proxies don't close an idle connection.
	ping := time.NewTicker(30 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			// One logical event = "data:" lines ended by a blank line.
			for _, line := range strings.Split(msg, "\n") {
				fmt.Fprintf(w, "data: %s\n", line)
			}
			fmt.Fprint(w, "\n")
			flusher.Flush()
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

// servePublish lets anything POST a message that gets pushed to all
// subscribers. The body is the message; an optional ?name= prefixes it.
func (h *hub) servePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 512*1024))
	if err != nil {
		http.Error(w, "read failed", http.StatusBadRequest)
		return
	}
	msg := strings.TrimRight(string(body), "\n")
	if name := r.URL.Query().Get("name"); name != "" {
		msg = name + ": " + msg
	}
	log.Printf("publish %q", msg)
	h.publish(msg)
	w.WriteHeader(http.StatusNoContent)
}

func runStart(args []string) {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	port := fs.Int("port", 8080, "Port to listen on")
	fs.Parse(args)

	h := newHub()
	mux := http.NewServeMux()
	mux.HandleFunc("/events", h.serveEvents)
	mux.HandleFunc("/publish", h.servePublish)

	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: mux,
	}

	// Graceful shutdown: on SIGINT/SIGTERM stop accepting connections and give
	// in-flight ones a few seconds to close.
	idleClosed := make(chan struct{})
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("shutting down...")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("graceful shutdown failed: %v", err)
		}
		close(idleClosed)
	}()

	log.Printf("SSE server listening on http://localhost:%d/events", *port)
	log.Printf("publish with: curl -d 'hi' http://localhost:%d/publish", *port)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
	<-idleClosed
	log.Println("stopped")
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

// runConnect opens the SSE stream and prints every event. It also reads stdin
// lines and POSTs them to /publish, so it feels like the broadcast-server
// client even though receiving and sending are now two separate HTTP calls.
func runConnect(args []string) {
	fs := flag.NewFlagSet("connect", flag.ExitOnError)
	rawURL := fs.String("url", "http://localhost:8080/events", "Server SSE URL")
	name := fs.String("name", "", "Display name (optional)")
	fs.Parse(args)

	resp, err := http.Get(*rawURL)
	if err != nil {
		log.Fatalf("could not connect to %s: %v", *rawURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("server returned %s", resp.Status)
	}

	publishURL := strings.Replace(*rawURL, "/events", "/publish", 1)
	if *name != "" {
		publishURL += "?name=" + *name
	}

	fmt.Printf("connected to %s — type a message and press Enter (Ctrl+C to quit)\n", *rawURL)

	done := make(chan struct{})

	// Read the event stream and print "data:" payloads.
	go func() {
		defer close(done)
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)
		var data []string
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "data: "):
				data = append(data, strings.TrimPrefix(line, "data: "))
			case line == "" && len(data) > 0:
				fmt.Printf("\r%s\n> ", strings.Join(data, "\n"))
				data = data[:0]
			}
			// ": ping", "retry:" and other fields are ignored.
		}
		if err := scanner.Err(); err != nil {
			log.Printf("connection closed: %v", err)
		}
	}()

	// Read stdin lines and POST them to /publish.
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		fmt.Print("> ")
		for scanner.Scan() {
			text := scanner.Text()
			if text == "" {
				fmt.Print("> ")
				continue
			}
			resp, err := http.Post(publishURL, "text/plain", strings.NewReader(text))
			if err != nil {
				log.Printf("send failed: %v", err)
				return
			}
			resp.Body.Close()
			fmt.Print("> ")
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-done:
	case <-sig:
		fmt.Println("\nclosing...")
	}
}
