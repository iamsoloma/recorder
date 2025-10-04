package main

import (
	"net"
	"sync"
)

type Notifier struct {
	mu     sync.RWMutex
	topics map[string][]chan string
}

func NewNotifier() *Notifier {
	return &Notifier{
		topics: make(map[string][]chan string),
	}
}

func (n *Notifier) HandleSubscribe(conn net.Conn, topic string) {
	ch := make(chan string)

	n.mu.Lock()
	n.topics[topic] = append(n.topics[topic], ch)
	n.mu.Unlock()

	go func() {
		for msg := range ch {
			conn.Write([]byte(topic + ": " + msg + "\n"))
		}
	}()
}

func (n *Notifier) HandlePublish(topic, message string) {
	n.mu.RLock()
	for _, ch := range n.topics[topic] {
		ch <- message
	}
	n.mu.RUnlock()
}
