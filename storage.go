package main

import (
	"sync"
	"time"
)

type Storage struct {
	data        map[string]string
	expirations map[string]time.Time
	mu          sync.RWMutex
}

func NewStorage() *Storage {
	return &Storage{
		data:        make(map[string]string),
		expirations: make(map[string]time.Time),
	}
}

func (s *Storage) Set(key, value string) {
	s.mu.Lock()
	s.data[key] = value
	s.mu.Unlock()
}

func (s *Storage) SetExpire(key string, expiration time.Duration) {
	s.mu.Lock()
	s.expirations[key] = time.Now().Add(expiration)
	s.mu.Unlock()
}

func (s *Storage) Get(key string) (string, bool) {
	s.mu.RLock()
	value, exist := s.data[key]
	s.mu.RUnlock()
	if !exist {
		return "", false
	} else {
		return value, exist
	}
}

func (s *Storage) Delete(key string) {
	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
}

func (s *Storage) Exists(key string) bool {
	s.mu.RLock()
	_, exist := s.data[key]
	s.mu.RUnlock()
	return exist
}

func (s *Storage) Keys() []string {
	s.mu.RLock()
	keys := make([]string, 0, len(s.data))
	for key := range s.data {
		keys = append(keys, key)
	}
	s.mu.RUnlock()
	return keys
}

func (s *Storage) StartExpirationCleaner() {
	go func() {
		for range time.Tick(1 * time.Second) {
			now := time.Now()
			s.mu.Lock()
			for key, exp := range s.expirations {
				if now.After(exp) {
					delete(s.data, key)
					delete(s.expirations, key)
				}
			}
			s.mu.Unlock()
		}
	}()
}
