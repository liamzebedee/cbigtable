package lsm

import (
	"sync"
	"sync/atomic"
)

// LSMTree implements the Log-Structured Merge Tree storage engine
// as described in the Bigtable paper
type LSMTree struct {
	memtable     *Memtable
	immutables   []*Memtable
	sstables     []*SSTable
	wal          *WriteAheadLog
	compactor    *Compactor
	
	memtableThreshold int64 // 64MB default
	mu                sync.RWMutex
	closed            atomic.Bool
}

// Cell represents a single data cell in Bigtable
type Cell struct {
	RowKey    []byte
	ColFamily string
	ColQual   []byte
	Timestamp int64
	Value     []byte
	Deleted   bool
}

// NewLSMTree creates a new LSM tree instance
func NewLSMTree(walPath string) (*LSMTree, error) {
	wal, err := NewWriteAheadLog(walPath)
	if err != nil {
		return nil, err
	}
	
	lsm := &LSMTree{
		memtable:          NewMemtable(),
		immutables:        make([]*Memtable, 0),
		sstables:          make([]*SSTable, 0),
		wal:               wal,
		memtableThreshold: 64 * 1024 * 1024, // 64MB
	}
	
	lsm.compactor = NewCompactor(lsm)
	return lsm, nil
}

// Put inserts a new cell into the LSM tree
func (lsm *LSMTree) Put(cell *Cell) error {
	if lsm.closed.Load() {
		return ErrClosed
	}
	
	// Write to WAL first for durability
	if err := lsm.wal.Append(cell); err != nil {
		return err
	}
	
	// Write to memtable
	lsm.mu.RLock()
	memtable := lsm.memtable
	lsm.mu.RUnlock()
	
	memtable.Put(cell)
	
	// Check if memtable needs flushing
	if memtable.Size() > lsm.memtableThreshold {
		go lsm.flushMemtable()
	}
	
	return nil
}

// Get retrieves a cell from the LSM tree
func (lsm *LSMTree) Get(rowKey []byte, colFamily, colQual string, timestamp int64) (*Cell, error) {
	if lsm.closed.Load() {
		return nil, ErrClosed
	}
	
	lsm.mu.RLock()
	defer lsm.mu.RUnlock()
	
	// Check memtable first
	if cell := lsm.memtable.Get(rowKey, colFamily, colQual, timestamp); cell != nil {
		if cell.Deleted {
			return nil, ErrNotFound
		}
		return cell, nil
	}
	
	// Check immutable memtables
	for i := len(lsm.immutables) - 1; i >= 0; i-- {
		if cell := lsm.immutables[i].Get(rowKey, colFamily, colQual, timestamp); cell != nil {
			if cell.Deleted {
				return nil, ErrNotFound
			}
			return cell, nil
		}
	}
	
	// Check SSTables from newest to oldest
	for i := len(lsm.sstables) - 1; i >= 0; i-- {
		if cell, err := lsm.sstables[i].Get(rowKey, colFamily, colQual, timestamp); err == nil {
			if cell.Deleted {
				return nil, ErrNotFound
			}
			return cell, nil
		}
	}
	
	return nil, ErrNotFound
}

// Scan creates a scanner for range queries
func (lsm *LSMTree) Scan(startKey, endKey []byte) *Scanner {
	lsm.mu.RLock()
	defer lsm.mu.RUnlock()
	
	scanner := &Scanner{
		startKey: startKey,
		endKey:   endKey,
	}
	
	// Add memtable iterator
	scanner.memtableIter = lsm.memtable.NewIterator(startKey, endKey)
	
	// Add immutable memtable iterators
	for _, immutable := range lsm.immutables {
		iter := immutable.NewIterator(startKey, endKey)
		scanner.immutableIters = append(scanner.immutableIters, iter)
	}
	
	// Add SSTable iterators for overlapping tables
	for _, sstable := range lsm.sstables {
		if sstable.OverlapsRange(startKey, endKey) {
			iter := sstable.NewIterator(startKey, endKey)
			scanner.sstableIters = append(scanner.sstableIters, iter)
		}
	}
	
	scanner.mergeIter = NewMergeIterator(scanner.getAllIterators())
	return scanner
}

// flushMemtable converts current memtable to SSTable
func (lsm *LSMTree) flushMemtable() error {
	lsm.mu.Lock()
	
	// Move current memtable to immutable list
	immutable := lsm.memtable
	lsm.memtable = NewMemtable()
	lsm.immutables = append(lsm.immutables, immutable)
	
	lsm.mu.Unlock()
	
	// Create SSTable from immutable memtable
	sstable, err := lsm.createSSTable(immutable)
	if err != nil {
		return err
	}
	
	lsm.mu.Lock()
	lsm.sstables = append(lsm.sstables, sstable)
	// Remove from immutable list
	lsm.immutables = lsm.immutables[1:]
	lsm.mu.Unlock()
	
	// Trigger compaction if needed
	lsm.compactor.ScheduleCompaction()
	
	return nil
}

// createSSTable builds an SSTable from a memtable
func (lsm *LSMTree) createSSTable(memtable *Memtable) (*SSTable, error) {
	builder := NewSSTableBuilder()
	
	iter := memtable.NewIterator(nil, nil)
	for iter.Valid() {
		cell := iter.Current()
		if err := builder.Add(cell); err != nil {
			return nil, err
		}
		iter.Next()
	}
	
	return builder.Build()
}

// Close gracefully shuts down the LSM tree
func (lsm *LSMTree) Close() error {
	if !lsm.closed.CompareAndSwap(false, true) {
		return nil // Already closed
	}
	
	// Flush remaining memtable
	if err := lsm.flushMemtable(); err != nil {
		return err
	}
	
	// Close WAL
	if err := lsm.wal.Close(); err != nil {
		return err
	}
	
	// Close compactor
	return lsm.compactor.Close()
}

// Recover replays WAL entries to rebuild memtable
func (lsm *LSMTree) Recover() error {
	return lsm.wal.Replay(func(cell *Cell) error {
		lsm.memtable.Put(cell)
		return nil
	})
}