package lsm

import (
	"container/heap"
	"io"
)

// Scanner provides iterator interface for range queries across the LSM tree
type Scanner struct {
	startKey        []byte
	endKey          []byte
	memtableIter    *MemtableIterator
	immutableIters  []*MemtableIterator
	sstableIters    []*SSTableIterator
	mergeIter       *MergeIterator
	current         *Cell
	valid           bool
}

// Iterator interface for different storage components
type Iterator interface {
	Valid() bool
	Current() *Cell
	Next()
	Key() []byte
}

// MergeIterator merges multiple iterators in sorted order
type MergeIterator struct {
	iterators []Iterator
	heap      *IteratorHeap
	current   *Cell
	valid     bool
}

// IteratorHeap implements heap.Interface for merge iterator
type IteratorHeap []Iterator

// SSTableIterator provides iteration over SSTable data
type SSTableIterator struct {
	sstable     *SSTable
	startKey    []byte
	endKey      []byte
	blockIdx    int
	entryIdx    int
	currentBlock *Block
	valid       bool
}

// NewMergeIterator creates a new merge iterator
func NewMergeIterator(iterators []Iterator) *MergeIterator {
	mi := &MergeIterator{
		iterators: iterators,
		heap:      &IteratorHeap{},
	}
	
	// Initialize heap with valid iterators
	for _, iter := range iterators {
		if iter.Valid() {
			heap.Push(mi.heap, iter)
		}
	}
	
	mi.advance()
	return mi
}

// Valid returns true if iterator is positioned at a valid element
func (mi *MergeIterator) Valid() bool {
	return mi.valid
}

// Current returns the current cell
func (mi *MergeIterator) Current() *Cell {
	return mi.current
}

// Next advances the iterator to the next unique key
func (mi *MergeIterator) Next() {
	if !mi.valid {
		return
	}
	
	currentKey := mi.current.Key()
	
	// Skip all iterators pointing to the same key
	for mi.heap.Len() > 0 {
		iter := (*mi.heap)[0]
		if compareKeys(iter.Current().Key(), currentKey) == 0 {
			iter.Next()
			if iter.Valid() {
				heap.Fix(mi.heap, 0)
			} else {
				heap.Pop(mi.heap)
			}
		} else {
			break
		}
	}
	
	mi.advance()
}

// advance moves to the next valid cell
func (mi *MergeIterator) advance() {
	mi.valid = false
	
	for mi.heap.Len() > 0 {
		iter := (*mi.heap)[0]
		cell := iter.Current()
		
		// Take the cell from the most recent source (first in heap)
		if !cell.Deleted {
			mi.current = cell
			mi.valid = true
			return
		}
		
		// Skip deleted cells
		iter.Next()
		if iter.Valid() {
			heap.Fix(mi.heap, 0)
		} else {
			heap.Pop(mi.heap)
		}
	}
}

// getAllIterators returns all iterators for the scanner
func (s *Scanner) getAllIterators() []Iterator {
	iterators := make([]Iterator, 0)
	
	if s.memtableIter != nil {
		iterators = append(iterators, s.memtableIter)
	}
	
	for _, iter := range s.immutableIters {
		iterators = append(iterators, iter)
	}
	
	for _, iter := range s.sstableIters {
		iterators = append(iterators, iter)
	}
	
	return iterators
}

// Valid returns true if scanner is positioned at a valid element
func (s *Scanner) Valid() bool {
	return s.mergeIter.Valid()
}

// Current returns the current cell
func (s *Scanner) Current() *Cell {
	return s.mergeIter.Current()
}

// Next advances the scanner
func (s *Scanner) Next() {
	s.mergeIter.Next()
}

// Close closes the scanner and releases resources
func (s *Scanner) Close() {
	// SSTable iterators might need cleanup
	for _, iter := range s.sstableIters {
		iter.Close()
	}
}

// NewSSTableIterator creates a new SSTable iterator
func (sst *SSTable) NewSSTableIterator(startKey, endKey []byte) *SSTableIterator {
	iter := &SSTableIterator{
		sstable:  sst,
		startKey: startKey,
		endKey:   endKey,
		blockIdx: -1,
	}
	
	iter.seekToStart()
	return iter
}

// seekToStart positions iterator at the start of the range
func (iter *SSTableIterator) seekToStart() {
	// Find the first block that might contain startKey
	if iter.startKey == nil {
		iter.blockIdx = 0
	} else {
		iter.blockIdx = iter.sstable.findBlock(iter.startKey)
	}
	
	if iter.blockIdx == -1 {
		iter.valid = false
		return
	}
	
	// Load the block
	if err := iter.loadBlock(); err != nil {
		iter.valid = false
		return
	}
	
	// Find the first entry >= startKey
	iter.entryIdx = 0
	if iter.startKey != nil {
		for iter.entryIdx < len(iter.currentBlock.entries) {
			if compareKeys(iter.currentBlock.entries[iter.entryIdx].key, iter.startKey) >= 0 {
				break
			}
			iter.entryIdx++
		}
	}
	
	iter.valid = iter.entryIdx < len(iter.currentBlock.entries) && iter.withinRange()
}

// loadBlock loads the current block
func (iter *SSTableIterator) loadBlock() error {
	if iter.blockIdx >= len(iter.sstable.index.entries) {
		return io.EOF
	}
	
	block, err := iter.sstable.loadBlock(iter.blockIdx)
	if err != nil {
		return err
	}
	
	iter.currentBlock = block
	return nil
}

// Valid returns true if iterator is positioned at a valid element
func (iter *SSTableIterator) Valid() bool {
	return iter.valid
}

// Current returns the current cell
func (iter *SSTableIterator) Current() *Cell {
	if !iter.valid {
		return nil
	}
	
	entry := iter.currentBlock.entries[iter.entryIdx]
	
	// Parse cell from entry
	cell, err := parseCellKey(entry.key)
	if err != nil {
		return nil
	}
	
	cell.Value = entry.value
	cell.Deleted = entry.deleted
	
	return cell
}

// Key returns the current key
func (iter *SSTableIterator) Key() []byte {
	if !iter.valid {
		return nil
	}
	
	return iter.currentBlock.entries[iter.entryIdx].key
}

// Next advances the iterator
func (iter *SSTableIterator) Next() {
	if !iter.valid {
		return
	}
	
	iter.entryIdx++
	
	// Check if we need to move to the next block
	if iter.entryIdx >= len(iter.currentBlock.entries) {
		iter.blockIdx++
		iter.entryIdx = 0
		
		if iter.blockIdx >= len(iter.sstable.index.entries) {
			iter.valid = false
			return
		}
		
		if err := iter.loadBlock(); err != nil {
			iter.valid = false
			return
		}
	}
	
	iter.valid = iter.withinRange()
}

// withinRange checks if current position is within iterator range
func (iter *SSTableIterator) withinRange() bool {
	if !iter.valid || iter.entryIdx >= len(iter.currentBlock.entries) {
		return false
	}
	
	key := iter.currentBlock.entries[iter.entryIdx].key
	
	if iter.endKey != nil && compareKeys(key, iter.endKey) >= 0 {
		return false
	}
	
	return true
}

// Close closes the iterator
func (iter *SSTableIterator) Close() {
	// Currently no cleanup needed for SSTable iterator
}

// Implement heap.Interface for IteratorHeap

func (h IteratorHeap) Len() int { return len(h) }

func (h IteratorHeap) Less(i, j int) bool {
	// Compare keys - we want the smallest key first
	keyI := h[i].Current().Key()
	keyJ := h[j].Current().Key()
	
	cmp := compareKeys(keyI, keyJ)
	if cmp != 0 {
		return cmp < 0
	}
	
	// If keys are equal, prefer the iterator with the most recent timestamp
	timestampI := h[i].Current().Timestamp
	timestampJ := h[j].Current().Timestamp
	
	return timestampI > timestampJ
}

func (h IteratorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *IteratorHeap) Push(x interface{}) {
	*h = append(*h, x.(Iterator))
}

func (h *IteratorHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

// Implement Iterator interface for MemtableIterator

func (iter *MemtableIterator) Key() []byte {
	if !iter.Valid() {
		return nil
	}
	return iter.Current().Key()
}

// SSTable iterator helper method
func (iter *SSTableIterator) getCurrentCell() *Cell {
	if !iter.valid {
		return nil
	}
	
	entry := iter.currentBlock.entries[iter.entryIdx]
	
	// Parse cell from entry
	cell, err := parseCellKey(entry.key)
	if err != nil {
		return nil
	}
	
	cell.Value = entry.value
	cell.Deleted = entry.deleted
	
	return cell
}