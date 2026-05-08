package smsproxy

import (
	"fmt"
	"sync"
)

type repository interface {
	update(id MessageID, newStatus MessageStatus) error
	save(id MessageID) error
	get(id MessageID) (MessageStatus, error)
}

type inMemoryRepository struct {
	db   map[MessageID]MessageStatus
	lock sync.RWMutex
}

func (r *inMemoryRepository) save(id MessageID) error {
	// Save the given MessageID with ACCEPTED status.
	// If the given MessageID already exists, return an error.
	r.lock.Lock()
	defer r.lock.Unlock()
	if _, exists := r.db[id]; exists {
		return fmt.Errorf("message ID already exists")
	}
	r.db[id] = Accepted
	return nil
}

func (r *inMemoryRepository) get(id MessageID) (MessageStatus, error) {
	// Return the status of the given message by its MessageID.
	// If not found, return NotFound status (not an error).
	r.lock.RLock()
	defer r.lock.RUnlock()
	if _, exists := r.db[id]; !exists {
		return NotFound, nil
	}
	return r.db[id], nil
}

func (r *inMemoryRepository) update(id MessageID, newStatus MessageStatus) error {
	// Set a new status for the given message.
	// If the message does not exist, return an error.
	// If the current status is Failed or Delivered, return an error — those are final statuses and cannot be overwritten.
	r.lock.Lock()
	defer r.lock.Unlock()
	if _, exists := r.db[id]; !exists {
		return fmt.Errorf("message ID not found")
	}
	if r.db[id] == Failed || r.db[id] == Delivered {
		return fmt.Errorf("final status cannot be overwritten")
	}
	r.db[id] = newStatus
	return nil
}

func newRepository() repository {
	return &inMemoryRepository{db: make(map[MessageID]MessageStatus), lock: sync.RWMutex{}}
}
