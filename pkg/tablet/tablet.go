package tablet

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liamzebedee/cryptobigtable/pkg/storage/lsm"
)

// Tablet represents a horizontal partition of a Bigtable table
// Each tablet handles a contiguous range of row keys
type Tablet struct {
	id          string
	startKey    []byte
	endKey      []byte
	lsmTree     *lsm.LSMTree
	size        atomic.Int64
	accessCount atomic.Int64
	lastAccess  atomic.Int64
	mu          sync.RWMutex
	
	// Tablet configuration
	splitThreshold int64 // 100-200MB as per Bigtable paper
	mergeThreshold int64 // 20MB threshold for merging
	
	// Metadata
	createTime time.Time
	server     string // Which tablet server owns this tablet
}

// TabletMetadata contains tablet information for the master
type TabletMetadata struct {
	ID         string
	StartKey   []byte
	EndKey     []byte
	Size       int64
	Server     string
	CreateTime time.Time
	LastAccess time.Time
}

// SplitResult contains information about a tablet split operation
type SplitResult struct {
	LeftTablet  *Tablet
	RightTablet *Tablet
	SplitKey    []byte
}

// NewTablet creates a new tablet with the specified key range
func NewTablet(id string, startKey, endKey []byte, walPath string) (*Tablet, error) {
	lsmTree, err := lsm.NewLSMTree(walPath)
	if err != nil {
		return nil, err
	}
	
	tablet := &Tablet{
		id:             id,
		startKey:       startKey,
		endKey:         endKey,
		lsmTree:        lsmTree,
		splitThreshold: 150 * 1024 * 1024, // 150MB (middle of 100-200MB range)
		mergeThreshold: 20 * 1024 * 1024,  // 20MB
		createTime:     time.Now(),
	}
	
	tablet.lastAccess.Store(time.Now().Unix())
	return tablet, nil
}

// Put inserts a cell into the tablet
func (t *Tablet) Put(cell *lsm.Cell) error {
	// Verify key is within tablet range
	if !t.containsKey(cell.RowKey) {
		return fmt.Errorf("key %s not in tablet range [%s, %s)", 
			string(cell.RowKey), string(t.startKey), string(t.endKey))
	}
	
	// Update access time
	t.lastAccess.Store(time.Now().Unix())
	t.accessCount.Add(1)
	
	// Insert into LSM tree
	if err := t.lsmTree.Put(cell); err != nil {
		return err
	}
	
	// Update size estimate
	cellSize := int64(len(cell.RowKey) + len(cell.ColFamily) + len(cell.ColQual) + len(cell.Value) + 8)
	t.size.Add(cellSize)
	
	return nil
}

// Get retrieves a cell from the tablet
func (t *Tablet) Get(rowKey []byte, colFamily, colQual string, timestamp int64) (*lsm.Cell, error) {
	// Verify key is within tablet range
	if !t.containsKey(rowKey) {
		return nil, fmt.Errorf("key %s not in tablet range [%s, %s)", 
			string(rowKey), string(t.startKey), string(t.endKey))
	}
	
	// Update access time
	t.lastAccess.Store(time.Now().Unix())
	t.accessCount.Add(1)
	
	return t.lsmTree.Get(rowKey, colFamily, colQual, timestamp)
}

// Scan creates a scanner for the specified key range within this tablet
func (t *Tablet) Scan(startKey, endKey []byte) *lsm.Scanner {
	// Intersect scan range with tablet range
	scanStart := t.startKey
	if startKey != nil && bytes.Compare(startKey, t.startKey) > 0 {
		scanStart = startKey
	}
	
	scanEnd := t.endKey
	if endKey != nil && (t.endKey == nil || bytes.Compare(endKey, t.endKey) < 0) {
		scanEnd = endKey
	}
	
	// Update access time
	t.lastAccess.Store(time.Now().Unix())
	t.accessCount.Add(1)
	
	return t.lsmTree.Scan(scanStart, scanEnd)
}

// containsKey checks if a key falls within this tablet's range
func (t *Tablet) containsKey(key []byte) bool {
	// Check start boundary
	if t.startKey != nil && bytes.Compare(key, t.startKey) < 0 {
		return false
	}
	
	// Check end boundary (exclusive)
	if t.endKey != nil && bytes.Compare(key, t.endKey) >= 0 {
		return false
	}
	
	return true
}

// ShouldSplit determines if the tablet should be split based on size
func (t *Tablet) ShouldSplit() bool {
	return t.EstimatedSize() >= t.splitThreshold
}

// ShouldMerge determines if the tablet should be merged (too small)
func (t *Tablet) ShouldMerge() bool {
	return t.EstimatedSize() <= t.mergeThreshold
}

// EstimatedSize returns the estimated size of the tablet in bytes
func (t *Tablet) EstimatedSize() int64 {
	return t.size.Load()
}

// Split divides the tablet into two tablets at the estimated midpoint
func (t *Tablet) Split() (*SplitResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	
	// Find a good split point by scanning through the data
	splitKey, err := t.findSplitPoint()
	if err != nil {
		return nil, err
	}
	
	if splitKey == nil {
		return nil, fmt.Errorf("cannot find suitable split point")
	}
	
	// Create left tablet (original start to split point)
	leftID := fmt.Sprintf("%s-left-%d", t.id, time.Now().Unix())
	leftWALPath := fmt.Sprintf("/tmp/wal/%s.wal", leftID)
	leftTablet, err := NewTablet(leftID, t.startKey, splitKey, leftWALPath)
	if err != nil {
		return nil, err
	}
	
	// Create right tablet (split point to original end)
	rightID := fmt.Sprintf("%s-right-%d", t.id, time.Now().Unix())
	rightWALPath := fmt.Sprintf("/tmp/wal/%s.wal", rightID)
	rightTablet, err := NewTablet(rightID, splitKey, t.endKey, rightWALPath)
	if err != nil {
		return nil, err
	}
	
	// Redistribute data to new tablets
	if err := t.redistributeData(leftTablet, rightTablet, splitKey); err != nil {
		return nil, err
	}
	
	return &SplitResult{
		LeftTablet:  leftTablet,
		RightTablet: rightTablet,
		SplitKey:    splitKey,
	}, nil
}

// findSplitPoint identifies a good key to split the tablet
func (t *Tablet) findSplitPoint() ([]byte, error) {
	scanner := t.lsmTree.Scan(t.startKey, t.endKey)
	defer scanner.Close()
	
	var keys [][]byte
	sampleRate := 100 // Sample every 100th key
	count := 0
	
	// Collect sample keys
	for scanner.Valid() {
		if count%sampleRate == 0 {
			key := make([]byte, len(scanner.Current().RowKey))
			copy(key, scanner.Current().RowKey)
			keys = append(keys, key)
		}
		scanner.Next()
		count++
		
		// Limit sample size
		if len(keys) >= 1000 {
			break
		}
	}
	
	if len(keys) < 2 {
		return nil, fmt.Errorf("insufficient data for split")
	}
	
	// Choose the median key as split point
	midIndex := len(keys) / 2
	return keys[midIndex], nil
}

// redistributeData moves data from the current tablet to the new tablets
func (t *Tablet) redistributeData(leftTablet, rightTablet *Tablet, splitKey []byte) error {
	scanner := t.lsmTree.Scan(t.startKey, t.endKey)
	defer scanner.Close()
	
	for scanner.Valid() {
		cell := scanner.Current()
		
		// Determine which tablet should receive this cell
		if bytes.Compare(cell.RowKey, splitKey) < 0 {
			if err := leftTablet.Put(cell); err != nil {
				return err
			}
		} else {
			if err := rightTablet.Put(cell); err != nil {
				return err
			}
		}
		
		scanner.Next()
	}
	
	return nil
}

// GetMetadata returns tablet metadata for the master server
func (t *Tablet) GetMetadata() *TabletMetadata {
	return &TabletMetadata{
		ID:         t.id,
		StartKey:   t.startKey,
		EndKey:     t.endKey,
		Size:       t.EstimatedSize(),
		Server:     t.server,
		CreateTime: t.createTime,
		LastAccess: time.Unix(t.lastAccess.Load(), 0),
	}
}

// SetServer sets the tablet server that owns this tablet
func (t *Tablet) SetServer(server string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.server = server
}

// GetServer returns the tablet server that owns this tablet
func (t *Tablet) GetServer() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.server
}

// GetKeyRange returns the key range for this tablet
func (t *Tablet) GetKeyRange() ([]byte, []byte) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.startKey, t.endKey
}

// GetAccessStats returns access statistics for load balancing
func (t *Tablet) GetAccessStats() (int64, time.Time) {
	accessCount := t.accessCount.Load()
	lastAccess := time.Unix(t.lastAccess.Load(), 0)
	return accessCount, lastAccess
}

// Close gracefully shuts down the tablet
func (t *Tablet) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	
	return t.lsmTree.Close()
}

// Recover rebuilds the tablet from WAL after a crash
func (t *Tablet) Recover() error {
	return t.lsmTree.Recover()
}

// ID returns the tablet identifier
func (t *Tablet) ID() string {
	return t.id
}

// String returns a string representation of the tablet
func (t *Tablet) String() string {
	return fmt.Sprintf("Tablet{id=%s, range=[%s,%s), size=%d, server=%s}", 
		t.id, string(t.startKey), string(t.endKey), t.EstimatedSize(), t.server)
}