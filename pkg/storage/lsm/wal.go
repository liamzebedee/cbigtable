package lsm

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// WriteAheadLog provides durability for memtable operations
type WriteAheadLog struct {
	file        *os.File
	writer      *bufio.Writer
	sequenceNum atomic.Uint64
	mu          sync.Mutex
	path        string
	syncPolicy  SyncPolicy
}

// SyncPolicy defines when to sync WAL to disk
type SyncPolicy int

const (
	SyncEveryWrite SyncPolicy = iota
	SyncPeriodic
	SyncOnClose
)

// WALEntry represents a single entry in the write-ahead log
type WALEntry struct {
	SequenceNum uint64
	Timestamp   int64
	Type        EntryType
	Cell        *Cell
	Checksum    uint32
}

// EntryType defines the type of WAL entry
type EntryType int

const (
	EntryTypePut EntryType = iota
	EntryTypeDelete
	EntryTypeCheckpoint
)

// NewWriteAheadLog creates a new write-ahead log
func NewWriteAheadLog(walPath string) (*WriteAheadLog, error) {
	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(walPath), 0755); err != nil {
		return nil, err
	}
	
	file, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	
	wal := &WriteAheadLog{
		file:       file,
		writer:     bufio.NewWriter(file),
		path:       walPath,
		syncPolicy: SyncEveryWrite,
	}
	
	// Read existing sequence number from file
	if err := wal.recoverSequenceNumber(); err != nil {
		return nil, err
	}
	
	return wal, nil
}

// Append adds a new entry to the WAL
func (wal *WriteAheadLog) Append(cell *Cell) error {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	
	entry := &WALEntry{
		SequenceNum: wal.sequenceNum.Add(1),
		Timestamp:   cell.Timestamp,
		Type:        EntryTypePut,
		Cell:        cell,
	}
	
	if cell.Deleted {
		entry.Type = EntryTypeDelete
	}
	
	// Serialize entry
	data, err := wal.serializeEntry(entry)
	if err != nil {
		return err
	}
	
	// Calculate checksum
	entry.Checksum = crc32.ChecksumIEEE(data)
	
	// Write entry header
	if err := wal.writeEntryHeader(entry); err != nil {
		return err
	}
	
	// Write entry data
	if _, err := wal.writer.Write(data); err != nil {
		return err
	}
	
	// Sync based on policy
	if wal.syncPolicy == SyncEveryWrite {
		if err := wal.writer.Flush(); err != nil {
			return err
		}
		if err := wal.file.Sync(); err != nil {
			return err
		}
	}
	
	return nil
}

// writeEntryHeader writes the entry header (sequence, timestamp, type, size, checksum)
func (wal *WriteAheadLog) writeEntryHeader(entry *WALEntry) error {
	header := make([]byte, 32)
	
	binary.LittleEndian.PutUint64(header[0:8], entry.SequenceNum)
	binary.LittleEndian.PutUint64(header[8:16], uint64(entry.Timestamp))
	binary.LittleEndian.PutUint32(header[16:20], uint32(entry.Type))
	
	// Calculate data size
	dataSize := wal.calculateDataSize(entry.Cell)
	binary.LittleEndian.PutUint32(header[20:24], uint32(dataSize))
	binary.LittleEndian.PutUint32(header[24:28], entry.Checksum)
	
	// Reserved space for future use
	binary.LittleEndian.PutUint32(header[28:32], 0)
	
	_, err := wal.writer.Write(header)
	return err
}

// serializeEntry converts a WAL entry to bytes
func (wal *WriteAheadLog) serializeEntry(entry *WALEntry) ([]byte, error) {
	cell := entry.Cell
	
	// Calculate total size
	totalSize := 4 + len(cell.RowKey) + // row key length + row key
		4 + len(cell.ColFamily) + // column family length + column family
		4 + len(cell.ColQual) + // column qualifier length + column qualifier
		4 + len(cell.Value) + // value length + value
		1 // deleted flag
	
	data := make([]byte, 0, totalSize)
	
	// Row key
	data = binary.LittleEndian.AppendUint32(data, uint32(len(cell.RowKey)))
	data = append(data, cell.RowKey...)
	
	// Column family
	data = binary.LittleEndian.AppendUint32(data, uint32(len(cell.ColFamily)))
	data = append(data, cell.ColFamily...)
	
	// Column qualifier
	data = binary.LittleEndian.AppendUint32(data, uint32(len(cell.ColQual)))
	data = append(data, cell.ColQual...)
	
	// Value
	data = binary.LittleEndian.AppendUint32(data, uint32(len(cell.Value)))
	data = append(data, cell.Value...)
	
	// Deleted flag
	if cell.Deleted {
		data = append(data, 1)
	} else {
		data = append(data, 0)
	}
	
	return data, nil
}

// calculateDataSize estimates the serialized size of a cell
func (wal *WriteAheadLog) calculateDataSize(cell *Cell) int {
	return 4 + len(cell.RowKey) +
		4 + len(cell.ColFamily) +
		4 + len(cell.ColQual) +
		4 + len(cell.Value) +
		1
}

// Replay reads the WAL and applies entries using the provided function
func (wal *WriteAheadLog) Replay(applyFunc func(*Cell) error) error {
	// Open WAL file for reading
	readFile, err := os.Open(wal.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No WAL file exists yet
		}
		return err
	}
	defer readFile.Close()
	
	reader := bufio.NewReader(readFile)
	
	for {
		entry, err := wal.readEntry(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		
		// Apply entry to memtable
		if err := applyFunc(entry.Cell); err != nil {
			return err
		}
		
		// Update sequence number
		if entry.SequenceNum > wal.sequenceNum.Load() {
			wal.sequenceNum.Store(entry.SequenceNum)
		}
	}
	
	return nil
}

// readEntry reads a single entry from the WAL
func (wal *WriteAheadLog) readEntry(reader *bufio.Reader) (*WALEntry, error) {
	// Read header
	header := make([]byte, 32)
	if _, err := io.ReadFull(reader, header); err != nil {
		return nil, err
	}
	
	entry := &WALEntry{
		SequenceNum: binary.LittleEndian.Uint64(header[0:8]),
		Timestamp:   int64(binary.LittleEndian.Uint64(header[8:16])),
		Type:        EntryType(binary.LittleEndian.Uint32(header[16:20])),
		Checksum:    binary.LittleEndian.Uint32(header[24:28]),
	}
	
	dataSize := binary.LittleEndian.Uint32(header[20:24])
	
	// Read entry data
	data := make([]byte, dataSize)
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, err
	}
	
	// Verify checksum
	actualChecksum := crc32.ChecksumIEEE(data)
	if actualChecksum != entry.Checksum {
		return nil, ErrCorruptedData
	}
	
	// Deserialize cell
	cell, err := wal.deserializeCell(data, entry.Type)
	if err != nil {
		return nil, err
	}
	
	entry.Cell = cell
	return entry, nil
}

// deserializeCell converts bytes back to a cell
func (wal *WriteAheadLog) deserializeCell(data []byte, entryType EntryType) (*Cell, error) {
	reader := NewByteReader(data)
	
	// Row key
	rowKeyLen, err := reader.ReadUint32()
	if err != nil {
		return nil, err
	}
	rowKey, err := reader.ReadBytes(int(rowKeyLen))
	if err != nil {
		return nil, err
	}
	
	// Column family
	colFamilyLen, err := reader.ReadUint32()
	if err != nil {
		return nil, err
	}
	colFamily, err := reader.ReadBytes(int(colFamilyLen))
	if err != nil {
		return nil, err
	}
	
	// Column qualifier
	colQualLen, err := reader.ReadUint32()
	if err != nil {
		return nil, err
	}
	colQual, err := reader.ReadBytes(int(colQualLen))
	if err != nil {
		return nil, err
	}
	
	// Value
	valueLen, err := reader.ReadUint32()
	if err != nil {
		return nil, err
	}
	value, err := reader.ReadBytes(int(valueLen))
	if err != nil {
		return nil, err
	}
	
	// Deleted flag
	deletedFlag, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}
	
	cell := &Cell{
		RowKey:    rowKey,
		ColFamily: string(colFamily),
		ColQual:   colQual,
		Value:     value,
		Deleted:   deletedFlag == 1 || entryType == EntryTypeDelete,
	}
	
	return cell, nil
}

// recoverSequenceNumber reads the last sequence number from the WAL
func (wal *WriteAheadLog) recoverSequenceNumber() error {
	stat, err := wal.file.Stat()
	if err != nil {
		return err
	}
	
	if stat.Size() == 0 {
		wal.sequenceNum.Store(0)
		return nil
	}
	
	// Read the last few entries to find the highest sequence number
	readFile, err := os.Open(wal.path)
	if err != nil {
		return err
	}
	defer readFile.Close()
	
	reader := bufio.NewReader(readFile)
	var maxSeq uint64
	
	for {
		entry, err := wal.readEntry(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			// If we can't read an entry, it might be corrupted
			// Just use what we have so far
			break
		}
		
		if entry.SequenceNum > maxSeq {
			maxSeq = entry.SequenceNum
		}
	}
	
	wal.sequenceNum.Store(maxSeq)
	return nil
}

// Sync forces a sync of the WAL to disk
func (wal *WriteAheadLog) Sync() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	
	if err := wal.writer.Flush(); err != nil {
		return err
	}
	
	return wal.file.Sync()
}

// Close closes the WAL file
func (wal *WriteAheadLog) Close() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	
	if err := wal.writer.Flush(); err != nil {
		return err
	}
	
	return wal.file.Close()
}

// CurrentSequence returns the current sequence number
func (wal *WriteAheadLog) CurrentSequence() uint64 {
	return wal.sequenceNum.Load()
}

// ByteReader is a helper for reading binary data
type ByteReader struct {
	data   []byte
	offset int
}

// NewByteReader creates a new byte reader
func NewByteReader(data []byte) *ByteReader {
	return &ByteReader{data: data}
}

// ReadUint32 reads a uint32 in little endian format
func (br *ByteReader) ReadUint32() (uint32, error) {
	if br.offset+4 > len(br.data) {
		return 0, io.ErrUnexpectedEOF
	}
	
	value := binary.LittleEndian.Uint32(br.data[br.offset : br.offset+4])
	br.offset += 4
	return value, nil
}

// ReadBytes reads n bytes
func (br *ByteReader) ReadBytes(n int) ([]byte, error) {
	if br.offset+n > len(br.data) {
		return nil, io.ErrUnexpectedEOF
	}
	
	result := make([]byte, n)
	copy(result, br.data[br.offset:br.offset+n])
	br.offset += n
	return result, nil
}

// ReadByte reads a single byte
func (br *ByteReader) ReadByte() (byte, error) {
	if br.offset >= len(br.data) {
		return 0, io.ErrUnexpectedEOF
	}
	
	value := br.data[br.offset]
	br.offset++
	return value, nil
}