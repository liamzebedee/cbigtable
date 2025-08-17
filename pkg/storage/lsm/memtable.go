package lsm

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
)

const (
	maxLevel = 32
	p        = 0.25 // Skip list probability
)

// Memtable represents an in-memory sorted data structure using skip list
type Memtable struct {
	skipList *SkipList
	size     atomic.Int64
	readonly atomic.Bool
}

// SkipList implements a concurrent skip list for the memtable
type SkipList struct {
	head   *SkipListNode
	level  int
	rng    *rand.Rand
	mu     sync.RWMutex
}

// SkipListNode represents a node in the skip list
type SkipListNode struct {
	cell    *Cell
	forward []*SkipListNode
	mu      sync.RWMutex
}

// NewMemtable creates a new memtable
func NewMemtable() *Memtable {
	return &Memtable{
		skipList: NewSkipList(),
	}
}

// NewSkipList creates a new skip list
func NewSkipList() *SkipList {
	head := &SkipListNode{
		forward: make([]*SkipListNode, maxLevel),
	}
	
	return &SkipList{
		head:  head,
		level: 1,
		rng:   rand.New(rand.NewSource(42)),
	}
}

// Key generates a sortable key for a cell
func (c *Cell) Key() []byte {
	// Bigtable key format: row_key:column_family:column_qualifier:timestamp
	key := make([]byte, 0, len(c.RowKey)+len(c.ColFamily)+len(c.ColQual)+8+3)
	key = append(key, c.RowKey...)
	key = append(key, ':')
	key = append(key, c.ColFamily...)
	key = append(key, ':')
	key = append(key, c.ColQual...)
	key = append(key, ':')
	
	// Reverse timestamp for newest-first ordering
	reverseTs := ^uint64(c.Timestamp)
	key = append(key, byte(reverseTs>>56), byte(reverseTs>>48), byte(reverseTs>>40), byte(reverseTs>>32),
		byte(reverseTs>>24), byte(reverseTs>>16), byte(reverseTs>>8), byte(reverseTs))
	
	return key
}

// compareKeys compares two cell keys
func compareKeys(a, b []byte) int {
	return bytes.Compare(a, b)
}

// Put inserts a cell into the memtable
func (m *Memtable) Put(cell *Cell) {
	if m.readonly.Load() {
		return
	}
	
	key := cell.Key()
	m.skipList.Put(key, cell)
	
	// Update size estimate
	size := len(cell.RowKey) + len(cell.ColFamily) + len(cell.ColQual) + len(cell.Value) + 8
	m.size.Add(int64(size))
}

// Get retrieves a cell from the memtable
func (m *Memtable) Get(rowKey []byte, colFamily, colQual string, timestamp int64) *Cell {
	searchCell := &Cell{
		RowKey:    rowKey,
		ColFamily: colFamily,
		ColQual:   []byte(colQual),
		Timestamp: timestamp,
	}
	
	key := searchCell.Key()
	return m.skipList.Get(key)
}

// Size returns the estimated size in bytes
func (m *Memtable) Size() int64 {
	return m.size.Load()
}

// SetReadonly marks the memtable as read-only
func (m *Memtable) SetReadonly() {
	m.readonly.Store(true)
}

// Put inserts a key-value pair into the skip list
func (sl *SkipList) Put(key []byte, cell *Cell) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	
	update := make([]*SkipListNode, maxLevel)
	current := sl.head
	
	// Find insertion point
	for i := sl.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && compareKeys(current.forward[i].cell.Key(), key) < 0 {
			current = current.forward[i]
		}
		update[i] = current
	}
	
	current = current.forward[0]
	
	// Update existing node or create new one
	if current != nil && compareKeys(current.cell.Key(), key) == 0 {
		current.mu.Lock()
		current.cell = cell
		current.mu.Unlock()
		return
	}
	
	// Create new node
	newLevel := sl.randomLevel()
	if newLevel > sl.level {
		for i := sl.level; i < newLevel; i++ {
			update[i] = sl.head
		}
		sl.level = newLevel
	}
	
	newNode := &SkipListNode{
		cell:    cell,
		forward: make([]*SkipListNode, newLevel),
	}
	
	for i := 0; i < newLevel; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}
}

// Get retrieves a value from the skip list
func (sl *SkipList) Get(key []byte) *Cell {
	sl.mu.RLock()
	defer sl.mu.RUnlock()
	
	current := sl.head
	
	for i := sl.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && compareKeys(current.forward[i].cell.Key(), key) < 0 {
			current = current.forward[i]
		}
	}
	
	current = current.forward[0]
	if current != nil && compareKeys(current.cell.Key(), key) == 0 {
		current.mu.RLock()
		cell := current.cell
		current.mu.RUnlock()
		return cell
	}
	
	return nil
}

// randomLevel generates a random level for skip list
func (sl *SkipList) randomLevel() int {
	level := 1
	for sl.rng.Float64() < p && level < maxLevel {
		level++
	}
	return level
}

// MemtableIterator provides iterator interface for memtable
type MemtableIterator struct {
	skipList  *SkipList
	current   *SkipListNode
	startKey  []byte
	endKey    []byte
	valid     bool
}

// NewIterator creates a new iterator for the memtable
func (m *Memtable) NewIterator(startKey, endKey []byte) *MemtableIterator {
	iter := &MemtableIterator{
		skipList: m.skipList,
		startKey: startKey,
		endKey:   endKey,
	}
	
	iter.seekToStart()
	return iter
}

// seekToStart positions iterator at the start key
func (iter *MemtableIterator) seekToStart() {
	iter.skipList.mu.RLock()
	defer iter.skipList.mu.RUnlock()
	
	current := iter.skipList.head
	
	// If no start key, begin at first element
	if iter.startKey == nil {
		iter.current = current.forward[0]
		iter.valid = iter.current != nil && iter.withinRange()
		return
	}
	
	// Find first element >= startKey
	for i := iter.skipList.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && compareKeys(current.forward[i].cell.Key(), iter.startKey) < 0 {
			current = current.forward[i]
		}
	}
	
	iter.current = current.forward[0]
	iter.valid = iter.current != nil && iter.withinRange()
}

// Valid returns true if iterator is positioned at a valid element
func (iter *MemtableIterator) Valid() bool {
	return iter.valid
}

// Current returns the current cell
func (iter *MemtableIterator) Current() *Cell {
	if !iter.valid {
		return nil
	}
	
	iter.current.mu.RLock()
	cell := iter.current.cell
	iter.current.mu.RUnlock()
	
	return cell
}

// Next advances the iterator
func (iter *MemtableIterator) Next() {
	if !iter.valid {
		return
	}
	
	iter.current = iter.current.forward[0]
	iter.valid = iter.current != nil && iter.withinRange()
}

// withinRange checks if current position is within iterator range
func (iter *MemtableIterator) withinRange() bool {
	if iter.current == nil {
		return false
	}
	
	key := iter.current.cell.Key()
	
	if iter.endKey != nil && compareKeys(key, iter.endKey) >= 0 {
		return false
	}
	
	return true
}