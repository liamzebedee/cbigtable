package master

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// LockService provides distributed coordination (replaces Chubby in original Bigtable)
// Using etcd as the backing store for simplicity and proven reliability
type LockService interface {
	AcquireLock(path string, ttl time.Duration) (Lock, error)
	ReleaseLock(lock Lock) error
	WatchDirectory(path string) (<-chan ServerEvent, error)
	Close() error
}

// Lock represents a distributed lock
type Lock interface {
	Path() string
	Renew() error
	Release() error
}

// ServerEvent represents changes in server directory
type ServerEvent struct {
	Type     EventType
	ServerID string
	Address  string
}

// EventType defines types of server events
type EventType int

const (
	EventTypeJoin EventType = iota
	EventTypeLeave
	EventTypeUpdate
)

// EtcdLockService implements LockService using etcd
type EtcdLockService struct {
	client   *clientv3.Client
	session  *concurrency.Session
	ctx      context.Context
	cancel   context.CancelFunc
}

// EtcdLock implements Lock using etcd
type EtcdLock struct {
	mutex   *concurrency.Mutex
	session *concurrency.Session
	path    string
}

// NewEtcdLockService creates a new etcd-based lock service
func NewEtcdLockService(endpoints string) (LockService, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoints},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	
	// Create session for distributed coordination
	session, err := concurrency.NewSession(client, concurrency.WithTTL(30))
	if err != nil {
		cancel()
		client.Close()
		return nil, err
	}

	return &EtcdLockService{
		client:  client,
		session: session,
		ctx:     ctx,
		cancel:  cancel,
	}, nil
}

// AcquireLock acquires a distributed lock at the specified path
func (els *EtcdLockService) AcquireLock(path string, ttl time.Duration) (Lock, error) {
	// Create a new session for this lock with specified TTL
	session, err := concurrency.NewSession(els.client, 
		concurrency.WithTTL(int(ttl.Seconds())))
	if err != nil {
		return nil, err
	}

	mutex := concurrency.NewMutex(session, path)
	
	// Acquire the lock
	if err := mutex.Lock(els.ctx); err != nil {
		session.Close()
		return nil, err
	}

	return &EtcdLock{
		mutex:   mutex,
		session: session,
		path:    path,
	}, nil
}

// ReleaseLock releases a distributed lock
func (els *EtcdLockService) ReleaseLock(lock Lock) error {
	if etcdLock, ok := lock.(*EtcdLock); ok {
		return etcdLock.Release()
	}
	return lock.Release()
}

// WatchDirectory monitors changes in a directory (for server registration)
func (els *EtcdLockService) WatchDirectory(path string) (<-chan ServerEvent, error) {
	eventChan := make(chan ServerEvent, 100)
	
	// Watch for changes in the directory
	watchChan := els.client.Watch(els.ctx, path, clientv3.WithPrefix())
	
	go func() {
		defer close(eventChan)
		
		for watchResp := range watchChan {
			for _, event := range watchResp.Events {
				serverEvent := ServerEvent{
					ServerID: string(event.Kv.Key),
					Address:  string(event.Kv.Value),
				}
				
				switch event.Type {
				case clientv3.EventTypePut:
					if event.IsCreate() {
						serverEvent.Type = EventTypeJoin
					} else {
						serverEvent.Type = EventTypeUpdate
					}
				case clientv3.EventTypeDelete:
					serverEvent.Type = EventTypeLeave
				}
				
				select {
				case eventChan <- serverEvent:
				case <-els.ctx.Done():
					return
				}
			}
		}
	}()
	
	return eventChan, nil
}

// Close shuts down the lock service
func (els *EtcdLockService) Close() error {
	els.cancel()
	if els.session != nil {
		els.session.Close()
	}
	return els.client.Close()
}

// Path returns the path of the lock
func (el *EtcdLock) Path() string {
	return el.path
}

// Renew extends the lock's TTL
func (el *EtcdLock) Renew() error {
	// etcd sessions automatically handle renewal through keep-alive
	// This is handled by the session's keep-alive mechanism
	return nil
}

// Release releases the lock
func (el *EtcdLock) Release() error {
	if err := el.mutex.Unlock(context.Background()); err != nil {
		return err
	}
	return el.session.Close()
}

// MockLockService provides a simple in-memory lock service for testing
type MockLockService struct {
	locks   map[string]*MockLock
	mu      sync.RWMutex
	events  chan ServerEvent
	closed  bool
}

// MockLock implements Lock for testing
type MockLock struct {
	path      string
	service   *MockLockService
	released  bool
}

// NewMockLockService creates a mock lock service for testing
func NewMockLockService() LockService {
	return &MockLockService{
		locks:  make(map[string]*MockLock),
		events: make(chan ServerEvent, 100),
	}
}

// AcquireLock acquires a mock lock
func (mls *MockLockService) AcquireLock(path string, ttl time.Duration) (Lock, error) {
	mls.mu.Lock()
	defer mls.mu.Unlock()
	
	if mls.closed {
		return nil, fmt.Errorf("lock service is closed")
	}
	
	if _, exists := mls.locks[path]; exists {
		return nil, fmt.Errorf("lock already held: %s", path)
	}
	
	lock := &MockLock{
		path:    path,
		service: mls,
	}
	
	mls.locks[path] = lock
	return lock, nil
}

// ReleaseLock releases a mock lock
func (mls *MockLockService) ReleaseLock(lock Lock) error {
	return lock.Release()
}

// WatchDirectory returns the event channel for mock service
func (mls *MockLockService) WatchDirectory(path string) (<-chan ServerEvent, error) {
	return mls.events, nil
}

// Close closes the mock lock service
func (mls *MockLockService) Close() error {
	mls.mu.Lock()
	defer mls.mu.Unlock()
	
	mls.closed = true
	close(mls.events)
	return nil
}

// Path returns the mock lock path
func (ml *MockLock) Path() string {
	return ml.path
}

// Renew is a no-op for mock locks
func (ml *MockLock) Renew() error {
	return nil
}

// Release releases the mock lock
func (ml *MockLock) Release() error {
	ml.service.mu.Lock()
	defer ml.service.mu.Unlock()
	
	if ml.released {
		return fmt.Errorf("lock already released")
	}
	
	delete(ml.service.locks, ml.path)
	ml.released = true
	return nil
}