package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	
	"github.com/golang/snappy"
)

const (
	blockSize     = 4096   // 4KB blocks
	footerSize    = 48     // Footer size in bytes
	magicNumber   = 0xdb4775248b80fb57
)

// SSTable represents a sorted string table (immutable on-disk structure)
type SSTable struct {
	file      *os.File
	size      int64
	minKey    []byte
	maxKey    []byte
	index     *BlockIndex
	bloom     *BloomFilter
	cache     *BlockCache
	mu        sync.RWMutex
}

// Block represents a data block in an SSTable
type Block struct {
	data         []byte
	uncompressed []byte
	entries      []*BlockEntry
	compressed   bool
}

// BlockEntry represents an entry within a block
type BlockEntry struct {
	key       []byte
	value     []byte
	timestamp int64
	deleted   bool
}

// BlockIndex maintains offsets to blocks in the SSTable
type BlockIndex struct {
	entries []IndexEntry
}

// IndexEntry maps key ranges to block offsets
type IndexEntry struct {
	firstKey []byte
	lastKey  []byte
	offset   int64
	size     int32
}

// SSTableBuilder helps construct new SSTables
type SSTableBuilder struct {
	file           *os.File
	currentBlock   *BlockBuilder
	index          *BlockIndex
	dataOffset     int64
	blockCount     int
	minKey         []byte
	maxKey         []byte
	bloom          *BloomFilter
}

// BlockBuilder constructs individual blocks
type BlockBuilder struct {
	buffer  *bytes.Buffer
	entries []*BlockEntry
	size    int
}

// NewSSTableBuilder creates a new SSTable builder
func NewSSTableBuilder() *SSTableBuilder {
	return &SSTableBuilder{
		currentBlock: NewBlockBuilder(),
		index:        &BlockIndex{entries: make([]IndexEntry, 0)},
		bloom:        NewBloomFilter(10000, 0.01), // 10k entries, 1% false positive
	}
}

// NewBlockBuilder creates a new block builder
func NewBlockBuilder() *BlockBuilder {
	return &BlockBuilder{
		buffer:  &bytes.Buffer{},
		entries: make([]*BlockEntry, 0),
	}
}

// Add inserts a cell into the SSTable being built
func (sb *SSTableBuilder) Add(cell *Cell) error {
	key := cell.Key()
	
	// Track min/max keys
	if sb.minKey == nil || compareKeys(key, sb.minKey) < 0 {
		sb.minKey = make([]byte, len(key))
		copy(sb.minKey, key)
	}
	if sb.maxKey == nil || compareKeys(key, sb.maxKey) > 0 {
		sb.maxKey = make([]byte, len(key))
		copy(sb.maxKey, key)
	}
	
	// Add to bloom filter
	sb.bloom.Add(key)
	
	entry := &BlockEntry{
		key:       key,
		value:     cell.Value,
		timestamp: cell.Timestamp,
		deleted:   cell.Deleted,
	}
	
	// Check if current block is full
	estimatedSize := len(key) + len(cell.Value) + 16 // overhead
	if sb.currentBlock.size+estimatedSize > blockSize {
		if err := sb.finishBlock(); err != nil {
			return err
		}
		sb.currentBlock = NewBlockBuilder()
	}
	
	return sb.currentBlock.Add(entry)
}

// Add inserts an entry into the block
func (bb *BlockBuilder) Add(entry *BlockEntry) error {
	bb.entries = append(bb.entries, entry)
	bb.size += len(entry.key) + len(entry.value) + 16
	return nil
}

// finishBlock completes the current block and writes it to file
func (sb *SSTableBuilder) finishBlock() error {
	if len(sb.currentBlock.entries) == 0 {
		return nil
	}
	
	// Build block data
	blockData, err := sb.currentBlock.Build()
	if err != nil {
		return err
	}
	
	// Compress block
	compressed := snappy.Encode(nil, blockData)
	
	// Calculate checksum
	checksum := crc32.ChecksumIEEE(compressed)
	
	// Write block header (size + checksum)
	header := make([]byte, 8)
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(compressed)))
	binary.LittleEndian.PutUint32(header[4:8], checksum)
	
	if _, err := sb.file.Write(header); err != nil {
		return err
	}
	
	// Write compressed block data
	if _, err := sb.file.Write(compressed); err != nil {
		return err
	}
	
	// Add to index
	firstKey := sb.currentBlock.entries[0].key
	lastKey := sb.currentBlock.entries[len(sb.currentBlock.entries)-1].key
	
	indexEntry := IndexEntry{
		firstKey: make([]byte, len(firstKey)),
		lastKey:  make([]byte, len(lastKey)),
		offset:   sb.dataOffset,
		size:     int32(len(compressed) + 8),
	}
	copy(indexEntry.firstKey, firstKey)
	copy(indexEntry.lastKey, lastKey)
	
	sb.index.entries = append(sb.index.entries, indexEntry)
	sb.dataOffset += int64(len(compressed) + 8)
	sb.blockCount++
	
	return nil
}

// Build constructs the block data
func (bb *BlockBuilder) Build() ([]byte, error) {
	bb.buffer.Reset()
	
	// Write number of entries
	if err := binary.Write(bb.buffer, binary.LittleEndian, uint32(len(bb.entries))); err != nil {
		return nil, err
	}
	
	// Write entries
	for _, entry := range bb.entries {
		// Key length and key
		if err := binary.Write(bb.buffer, binary.LittleEndian, uint32(len(entry.key))); err != nil {
			return nil, err
		}
		if _, err := bb.buffer.Write(entry.key); err != nil {
			return nil, err
		}
		
		// Value length and value
		if err := binary.Write(bb.buffer, binary.LittleEndian, uint32(len(entry.value))); err != nil {
			return nil, err
		}
		if _, err := bb.buffer.Write(entry.value); err != nil {
			return nil, err
		}
		
		// Timestamp and deleted flag
		if err := binary.Write(bb.buffer, binary.LittleEndian, entry.timestamp); err != nil {
			return nil, err
		}
		if err := binary.Write(bb.buffer, binary.LittleEndian, entry.deleted); err != nil {
			return nil, err
		}
	}
	
	return bb.buffer.Bytes(), nil
}

// Build completes SSTable construction
func (sb *SSTableBuilder) Build() (*SSTable, error) {
	// Create temporary file
	tmpFile, err := os.CreateTemp("", "sstable_*.sst")
	if err != nil {
		return nil, err
	}
	
	sb.file = tmpFile
	
	// Finish current block
	if err := sb.finishBlock(); err != nil {
		return nil, err
	}
	
	// Write index
	indexOffset := sb.dataOffset
	indexData, err := sb.serializeIndex()
	if err != nil {
		return nil, err
	}
	
	if _, err := sb.file.Write(indexData); err != nil {
		return nil, err
	}
	
	// Write bloom filter
	bloomOffset := sb.dataOffset + int64(len(indexData))
	bloomData, err := sb.bloom.Serialize()
	if err != nil {
		return nil, err
	}
	
	if _, err := sb.file.Write(bloomData); err != nil {
		return nil, err
	}
	
	// Write footer
	footer := make([]byte, footerSize)
	binary.LittleEndian.PutUint64(footer[0:8], uint64(indexOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(len(indexData)))
	binary.LittleEndian.PutUint64(footer[16:24], uint64(bloomOffset))
	binary.LittleEndian.PutUint64(footer[24:32], uint64(len(bloomData)))
	binary.LittleEndian.PutUint64(footer[32:40], magicNumber)
	
	if _, err := sb.file.Write(footer); err != nil {
		return nil, err
	}
	
	// Get file size
	fileInfo, err := sb.file.Stat()
	if err != nil {
		return nil, err
	}
	
	// Create SSTable
	sstable := &SSTable{
		file:   sb.file,
		size:   fileInfo.Size(),
		minKey: sb.minKey,
		maxKey: sb.maxKey,
		index:  sb.index,
		bloom:  sb.bloom,
		cache:  NewBlockCache(1024), // 1MB cache
	}
	
	return sstable, nil
}

// serializeIndex converts index to bytes
func (sb *SSTableBuilder) serializeIndex() ([]byte, error) {
	buffer := &bytes.Buffer{}
	
	// Write number of entries
	if err := binary.Write(buffer, binary.LittleEndian, uint32(len(sb.index.entries))); err != nil {
		return nil, err
	}
	
	// Write each entry
	for _, entry := range sb.index.entries {
		// First key
		if err := binary.Write(buffer, binary.LittleEndian, uint32(len(entry.firstKey))); err != nil {
			return nil, err
		}
		if _, err := buffer.Write(entry.firstKey); err != nil {
			return nil, err
		}
		
		// Last key
		if err := binary.Write(buffer, binary.LittleEndian, uint32(len(entry.lastKey))); err != nil {
			return nil, err
		}
		if _, err := buffer.Write(entry.lastKey); err != nil {
			return nil, err
		}
		
		// Offset and size
		if err := binary.Write(buffer, binary.LittleEndian, entry.offset); err != nil {
			return nil, err
		}
		if err := binary.Write(buffer, binary.LittleEndian, entry.size); err != nil {
			return nil, err
		}
	}
	
	return buffer.Bytes(), nil
}

// Get retrieves a cell from the SSTable
func (sst *SSTable) Get(rowKey []byte, colFamily, colQual string, timestamp int64) (*Cell, error) {
	searchCell := &Cell{
		RowKey:    rowKey,
		ColFamily: colFamily,
		ColQual:   []byte(colQual),
		Timestamp: timestamp,
	}
	
	key := searchCell.Key()
	
	// Check bloom filter first
	if !sst.bloom.MayContain(key) {
		return nil, ErrNotFound
	}
	
	// Find the appropriate block using index
	blockIdx := sst.findBlock(key)
	if blockIdx == -1 {
		return nil, ErrNotFound
	}
	
	// Load and search block
	block, err := sst.loadBlock(blockIdx)
	if err != nil {
		return nil, err
	}
	
	return block.Search(key)
}

// findBlock locates the block that might contain the key
func (sst *SSTable) findBlock(key []byte) int {
	for i, entry := range sst.index.entries {
		if compareKeys(key, entry.firstKey) >= 0 && compareKeys(key, entry.lastKey) <= 0 {
			return i
		}
	}
	return -1
}

// loadBlock reads and decompresses a block from disk
func (sst *SSTable) loadBlock(blockIdx int) (*Block, error) {
	entry := sst.index.entries[blockIdx]
	
	// Check cache first
	cacheKey := fmt.Sprintf("%p:%d", sst, blockIdx)
	if block, found := sst.cache.Get(cacheKey); found {
		return block.(*Block), nil
	}
	
	// Read block from file
	sst.mu.RLock()
	defer sst.mu.RUnlock()
	
	if _, err := sst.file.Seek(entry.offset, io.SeekStart); err != nil {
		return nil, err
	}
	
	// Read header
	header := make([]byte, 8)
	if _, err := sst.file.Read(header); err != nil {
		return nil, err
	}
	
	compressedSize := binary.LittleEndian.Uint32(header[0:4])
	expectedChecksum := binary.LittleEndian.Uint32(header[4:8])
	
	// Read compressed data
	compressed := make([]byte, compressedSize)
	if _, err := sst.file.Read(compressed); err != nil {
		return nil, err
	}
	
	// Verify checksum
	actualChecksum := crc32.ChecksumIEEE(compressed)
	if actualChecksum != expectedChecksum {
		return nil, fmt.Errorf("block checksum mismatch")
	}
	
	// Decompress
	uncompressed, err := snappy.Decode(nil, compressed)
	if err != nil {
		return nil, err
	}
	
	// Parse block
	block, err := sst.parseBlock(uncompressed)
	if err != nil {
		return nil, err
	}
	
	// Cache the block
	sst.cache.Put(cacheKey, block)
	
	return block, nil
}

// parseBlock converts raw bytes into a block structure
func (sst *SSTable) parseBlock(data []byte) (*Block, error) {
	reader := bytes.NewReader(data)
	
	// Read number of entries
	var numEntries uint32
	if err := binary.Read(reader, binary.LittleEndian, &numEntries); err != nil {
		return nil, err
	}
	
	entries := make([]*BlockEntry, numEntries)
	
	// Read each entry
	for i := uint32(0); i < numEntries; i++ {
		entry := &BlockEntry{}
		
		// Read key
		var keyLen uint32
		if err := binary.Read(reader, binary.LittleEndian, &keyLen); err != nil {
			return nil, err
		}
		entry.key = make([]byte, keyLen)
		if _, err := reader.Read(entry.key); err != nil {
			return nil, err
		}
		
		// Read value
		var valueLen uint32
		if err := binary.Read(reader, binary.LittleEndian, &valueLen); err != nil {
			return nil, err
		}
		entry.value = make([]byte, valueLen)
		if _, err := reader.Read(entry.value); err != nil {
			return nil, err
		}
		
		// Read timestamp and deleted flag
		if err := binary.Read(reader, binary.LittleEndian, &entry.timestamp); err != nil {
			return nil, err
		}
		if err := binary.Read(reader, binary.LittleEndian, &entry.deleted); err != nil {
			return nil, err
		}
		
		entries[i] = entry
	}
	
	return &Block{
		data:         data,
		uncompressed: data,
		entries:      entries,
		compressed:   false,
	}, nil
}

// Search finds an entry in the block
func (b *Block) Search(key []byte) (*Cell, error) {
	// Binary search within block
	left, right := 0, len(b.entries)-1
	
	for left <= right {
		mid := (left + right) / 2
		cmp := compareKeys(b.entries[mid].key, key)
		
		if cmp == 0 {
			entry := b.entries[mid]
			// Parse key to extract cell components
			cell, err := parseCellKey(entry.key)
			if err != nil {
				return nil, err
			}
			cell.Value = entry.value
			cell.Deleted = entry.deleted
			return cell, nil
		} else if cmp < 0 {
			left = mid + 1
		} else {
			right = mid - 1
		}
	}
	
	return nil, ErrNotFound
}

// parseCellKey extracts cell components from encoded key
func parseCellKey(key []byte) (*Cell, error) {
	parts := bytes.Split(key, []byte(":"))
	if len(parts) != 4 {
		return nil, fmt.Errorf("invalid key format")
	}
	
	// Extract timestamp (reverse the encoding)
	if len(parts[3]) != 8 {
		return nil, fmt.Errorf("invalid timestamp format")
	}
	
	reverseTs := binary.BigEndian.Uint64(parts[3])
	timestamp := int64(^reverseTs)
	
	return &Cell{
		RowKey:    parts[0],
		ColFamily: string(parts[1]),
		ColQual:   parts[2],
		Timestamp: timestamp,
	}, nil
}

// OverlapsRange checks if SSTable overlaps with key range
func (sst *SSTable) OverlapsRange(startKey, endKey []byte) bool {
	if startKey != nil && compareKeys(sst.maxKey, startKey) < 0 {
		return false
	}
	if endKey != nil && compareKeys(sst.minKey, endKey) >= 0 {
		return false
	}
	return true
}

// NewIterator creates an iterator for the SSTable
func (sst *SSTable) NewIterator(startKey, endKey []byte) *SSTableIterator {
	return &SSTableIterator{
		sstable:  sst,
		startKey: startKey,
		endKey:   endKey,
	}
}

// Close closes the SSTable file
func (sst *SSTable) Close() error {
	return sst.file.Close()
}