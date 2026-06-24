package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queueState struct {
	messages []string
	waiters  []chan string
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queueState
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queueState)}
}

func (b *broker) queue(name string) *queueState {
	q := b.queues[name]
	if q == nil {
		q = &queueState{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) Put(name, message string) {
	b.mu.Lock()
	q := b.queue(name)
	if len(q.waiters) > 0 {
		waiter := q.waiters[0]
		q.waiters = q.waiters[1:]
		b.mu.Unlock()
		waiter <- message
		return
	}
	q.messages = append(q.messages, message)
	b.mu.Unlock()
}

func (b *broker) Get(name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.queue(name)
	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		b.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		b.mu.Unlock()
		return "", false
	}
	waiter := make(chan string, 1)
	q.waiters = append(q.waiters, waiter)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-waiter:
		return msg, true
	case <-timer.C:
		b.mu.Lock()
		q = b.queue(name)
		for i, w := range q.waiters {
			if w == waiter {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				b.mu.Unlock()
				return "", false
			}
		}
		b.mu.Unlock()
		msg := <-waiter
		return msg, true
	}
}

type handler struct {
	b *broker
}

func queueName(path string) string {
	return strings.TrimPrefix(path, "/")
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := queueName(r.URL.Path)
	if name == "" {
		http.NotFound(w, r)
		return
	}

	switch r.Method {
	case http.MethodPut:
		values, ok := r.URL.Query()["v"]
		if !ok || len(values) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		h.b.Put(name, values[0])
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		var timeout time.Duration
		if raw := r.URL.Query().Get("timeout"); raw != "" {
			seconds, err := strconv.Atoi(raw)
			if err != nil || seconds < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			timeout = time.Duration(seconds) * time.Second
		}

		msg, ok := h.b.Get(name, timeout)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, msg)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: broker <port>")
	}

	port, err := strconv.Atoi(os.Args[1])
	if err != nil || port < 1 || port > 65535 {
		log.Fatal("port must be integer in range 1..65535")
	}

	h := &handler{b: newBroker()}
	log.Fatal(http.ListenAndServe(":"+strconv.Itoa(port), h))
}
