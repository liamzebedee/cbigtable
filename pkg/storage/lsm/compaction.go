package lsm

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// Compactor manages background compaction of SSTables
type Compactor struct {
	lsm              *LSMTree
	compactionQueue  chan CompactionTask
	running          bool
	mu               sync.RWMutex
	stats            CompactionStats
	config           CompactionConfig
}

// CompactionTask represents a compaction operation
type CompactionTask struct {
	Type     CompactionType
	SSTables []*SSTable
	Level    int
}

// CompactionType defines different types of compactions
type CompactionType int

const (
	MinorCompaction CompactionType = iota // Memtable to SSTable
	MergeCompaction                       // Multiple SSTables to one
	MajorCompaction                       // All SSTables to one
)

// CompactionConfig holds compaction parameters
type CompactionConfig struct {
	MaxSSTables     int     // Max SSTables before triggering compaction
	SizeRatio       float64 // Size ratio threshold for compaction
	MaxLevel        int     // Maximum number of levels
	CompactionRate  int     // Max concurrent compactions
}

// CompactionStats tracks compaction metrics
type CompactionStats struct {
	TotalCompactions int64
	BytesCompacted   int64
	CompactionTime   time.Duration
	LastCompaction   time.Time
}

// NewCompactor creates a new compactor instance
func NewCompactor(lsm *LSMTree) *Compactor {
	return &Compactor{
		lsm:             lsm,
		compactionQueue: make(chan CompactionTask, 100),
		config: CompactionConfig{
			MaxSSTables:    10,
			SizeRatio:      2.0,
			MaxLevel:       7,
			CompactionRate: 2,
		},
	}
}

// Start begins the compaction background process
func (c *Compactor) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if c.running {
		return
	}
	
	c.running = true
	
	// Start compaction workers
	for i := 0; i < c.config.CompactionRate; i++ {
		go c.worker()
	}
	
	// Start compaction scheduler
	go c.scheduler()
}

// Stop gracefully stops the compactor
func (c *Compactor) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	c.running = false
	close(c.compactionQueue)
}

// Close stops the compactor and waits for completion
func (c *Compactor) Close() error {
	c.Stop()
	return nil
}

// ScheduleCompaction triggers a compaction check
func (c *Compactor) ScheduleCompaction() {
	if !c.running {
		return
	}
	
	go c.evaluateCompaction()
}

// worker processes compaction tasks
func (c *Compactor) worker() {
	for task := range c.compactionQueue {
		if err := c.executeCompaction(task); err != nil {
			// Log error but continue processing
			fmt.Printf("Compaction error: %v\n", err)
		}
	}
}

// scheduler periodically checks for compaction opportunities
func (c *Compactor) scheduler() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for c.running {
		select {
		case <-ticker.C:
			c.evaluateCompaction()
		}
	}
}

// evaluateCompaction checks if compaction is needed
func (c *Compactor) evaluateCompaction() {
	c.lsm.mu.RLock()
	sstables := make([]*SSTable, len(c.lsm.sstables))
	copy(sstables, c.lsm.sstables)
	c.lsm.mu.RUnlock()
	
	// Check if we have too many SSTables
	if len(sstables) >= c.config.MaxSSTables {
		task := CompactionTask{
			Type:     MergeCompaction,
			SSTables: sstables,
			Level:    0,
		}
		
		select {
		case c.compactionQueue <- task:
		default:
			// Queue is full, skip this compaction
		}
		return
	}
	
	// Check size-based compaction
	if c.shouldCompactBySize(sstables) {
		task := CompactionTask{
			Type:     MergeCompaction,
			SSTables: c.selectCompactionCandidates(sstables),
			Level:    0,
		}
		
		select {
		case c.compactionQueue <- task:
		default:
			// Queue is full, skip this compaction
		}
	}
}

// shouldCompactBySize determines if compaction is needed based on size ratios
func (c *Compactor) shouldCompactBySize(sstables []*SSTable) bool {
	if len(sstables) < 2 {
		return false
	}
	
	// Sort by creation time (oldest first)
	sort.Slice(sstables, func(i, j int) bool {
		return sstables[i].size < sstables[j].size
	})
	
	// Check if the size ratio exceeds threshold
	for i := 1; i < len(sstables); i++ {
		ratio := float64(sstables[i].size) / float64(sstables[i-1].size)
		if ratio > c.config.SizeRatio {
			return true
		}
	}
	
	return false
}

// selectCompactionCandidates chooses which SSTables to compact
func (c *Compactor) selectCompactionCandidates(sstables []*SSTable) []*SSTable {
	// For simplicity, select the smallest SSTables first
	sort.Slice(sstables, func(i, j int) bool {
		return sstables[i].size < sstables[j].size
	})
	
	// Take up to half of the SSTables
	maxCandidates := len(sstables) / 2
	if maxCandidates < 2 {
		maxCandidates = 2
	}
	if maxCandidates > len(sstables) {
		maxCandidates = len(sstables)
	}
	
	return sstables[:maxCandidates]
}

// executeCompaction performs the actual compaction
func (c *Compactor) executeCompaction(task CompactionTask) error {
	startTime := time.Now()
	
	switch task.Type {
	case MergeCompaction:
		return c.executeMergeCompaction(task.SSTables)
	case MajorCompaction:
		return c.executeMajorCompaction(task.SSTables)
	default:
		return fmt.Errorf("unknown compaction type: %v", task.Type)
	}
	
	// Update stats
	c.mu.Lock()
	c.stats.TotalCompactions++
	c.stats.CompactionTime += time.Since(startTime)
	c.stats.LastCompaction = time.Now()
	c.mu.Unlock()
	
	return nil
}

// executeMergeCompaction merges multiple SSTables into one
func (c *Compactor) executeMergeCompaction(sstables []*SSTable) error {
	if len(sstables) < 2 {
		return nil // Nothing to merge
	}
	
	// Create iterators for all SSTables
	iterators := make([]Iterator, len(sstables))
	for i, sstable := range sstables {
		iterators[i] = sstable.NewIterator(nil, nil)
	}
	
	// Create merge iterator
	mergeIter := NewMergeIterator(iterators)
	
	// Create new SSTable builder
	builder := NewSSTableBuilder()
	
	// Merge all entries
	for mergeIter.Valid() {
		cell := mergeIter.Current()
		if err := builder.Add(cell); err != nil {
			return err
		}
		mergeIter.Next()
	}
	
	// Build the new SSTable
	newSSTable, err := builder.Build()
	if err != nil {
		return err
	}
	
	// Atomically replace old SSTables with new one
	c.lsm.mu.Lock()
	defer c.lsm.mu.Unlock()
	
	// Remove old SSTables
	newSSTables := make([]*SSTable, 0, len(c.lsm.sstables))
	for _, existing := range c.lsm.sstables {
		shouldRemove := false
		for _, toRemove := range sstables {
			if existing == toRemove {
				shouldRemove = true
				break
			}
		}
		if !shouldRemove {
			newSSTables = append(newSSTables, existing)
		}
	}
	
	// Add new SSTable
	newSSTables = append(newSSTables, newSSTable)
	c.lsm.sstables = newSSTables
	
	// Close old SSTables
	for _, sstable := range sstables {
		sstable.Close()
	}
	
	// Update stats
	var bytesCompacted int64
	for _, sstable := range sstables {
		bytesCompacted += sstable.size
	}
	c.stats.BytesCompacted += bytesCompacted
	
	return nil
}

// executeMajorCompaction compacts all SSTables into one
func (c *Compactor) executeMajorCompaction(sstables []*SSTable) error {
	return c.executeMergeCompaction(sstables)
}

// Stats returns current compaction statistics
func (c *Compactor) Stats() CompactionStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	return c.stats
}

// IsRunning returns whether the compactor is currently running
func (c *Compactor) IsRunning() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	return c.running
}

// QueueSize returns the current size of the compaction queue
func (c *Compactor) QueueSize() int {
	return len(c.compactionQueue)
}

// TriggerMajorCompaction forces a major compaction of all SSTables
func (c *Compactor) TriggerMajorCompaction() error {
	c.lsm.mu.RLock()
	sstables := make([]*SSTable, len(c.lsm.sstables))
	copy(sstables, c.lsm.sstables)
	c.lsm.mu.RUnlock()
	
	if len(sstables) == 0 {
		return nil
	}
	
	task := CompactionTask{
		Type:     MajorCompaction,
		SSTables: sstables,
		Level:    0,
	}
	
	select {
	case c.compactionQueue <- task:
		return nil
	default:
		return ErrCompactionInProgress
	}
}