package lsm

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLSMTreeBasicOperations(t *testing.T) {
	// Create temporary WAL file
	walPath := "/tmp/test_lsm.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(t, err)
	defer lsm.Close()
	
	// Test Put and Get
	cell := &Cell{
		RowKey:    []byte("user123"),
		ColFamily: "profile",
		ColQual:   []byte("name"),
		Timestamp: time.Now().UnixNano(),
		Value:     []byte("John Doe"),
	}
	
	err = lsm.Put(cell)
	require.NoError(t, err)
	
	// Get the cell back
	retrieved, err := lsm.Get(cell.RowKey, cell.ColFamily, string(cell.ColQual), cell.Timestamp)
	require.NoError(t, err)
	assert.Equal(t, cell.Value, retrieved.Value)
	assert.Equal(t, cell.RowKey, retrieved.RowKey)
	assert.Equal(t, cell.ColFamily, retrieved.ColFamily)
}

func TestLSMTreeDeletes(t *testing.T) {
	walPath := "/tmp/test_lsm_del.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(t, err)
	defer lsm.Close()
	
	// Put a cell
	cell := &Cell{
		RowKey:    []byte("user123"),
		ColFamily: "profile",
		ColQual:   []byte("name"),
		Timestamp: time.Now().UnixNano(),
		Value:     []byte("John Doe"),
	}
	
	err = lsm.Put(cell)
	require.NoError(t, err)
	
	// Delete the cell
	deleteCell := &Cell{
		RowKey:    cell.RowKey,
		ColFamily: cell.ColFamily,
		ColQual:   cell.ColQual,
		Timestamp: time.Now().UnixNano(),
		Deleted:   true,
	}
	
	err = lsm.Put(deleteCell)
	require.NoError(t, err)
	
	// Try to get the cell - should return not found
	_, err = lsm.Get(cell.RowKey, cell.ColFamily, string(cell.ColQual), time.Now().UnixNano())
	assert.Equal(t, ErrNotFound, err)
}

func TestLSMTreeScan(t *testing.T) {
	walPath := "/tmp/test_lsm_scan.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(t, err)
	defer lsm.Close()
	
	// Insert multiple cells
	users := []string{"user001", "user002", "user003", "user004", "user005"}
	timestamp := time.Now().UnixNano()
	
	for _, user := range users {
		cell := &Cell{
			RowKey:    []byte(user),
			ColFamily: "profile",
			ColQual:   []byte("name"),
			Timestamp: timestamp,
			Value:     []byte(fmt.Sprintf("Name of %s", user)),
		}
		
		err = lsm.Put(cell)
		require.NoError(t, err)
	}
	
	// Scan the range
	scanner := lsm.Scan([]byte("user002"), []byte("user004"))
	defer scanner.Close()
	
	var found []string
	for scanner.Valid() {
		cell := scanner.Current()
		found = append(found, string(cell.RowKey))
		scanner.Next()
	}
	
	// Should find user002 and user003 (user004 is exclusive)
	expected := []string{"user002", "user003"}
	assert.Equal(t, expected, found)
}

func TestLSMTreeMemtableFlush(t *testing.T) {
	walPath := "/tmp/test_lsm_flush.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(t, err)
	defer lsm.Close()
	
	// Set a small memtable threshold for testing
	lsm.memtableThreshold = 1024 // 1KB
	
	// Insert enough data to trigger a flush
	timestamp := time.Now().UnixNano()
	for i := 0; i < 100; i++ {
		cell := &Cell{
			RowKey:    []byte(fmt.Sprintf("user%03d", i)),
			ColFamily: "profile",
			ColQual:   []byte("description"),
			Timestamp: timestamp,
			Value:     []byte(fmt.Sprintf("This is a long description for user %d with lots of text to make it bigger", i)),
		}
		
		err = lsm.Put(cell)
		require.NoError(t, err)
	}
	
	// Give time for background flush
	time.Sleep(100 * time.Millisecond)
	
	// Verify we can still read the data
	cell, err := lsm.Get([]byte("user050"), "profile", "description", timestamp)
	require.NoError(t, err)
	assert.Contains(t, string(cell.Value), "user 50")
}

func TestLSMTreeRecovery(t *testing.T) {
	walPath := "/tmp/test_lsm_recovery.wal"
	defer os.Remove(walPath)
	
	// Create LSM tree and insert data
	lsm1, err := NewLSMTree(walPath)
	require.NoError(t, err)
	
	cell := &Cell{
		RowKey:    []byte("user123"),
		ColFamily: "profile",
		ColQual:   []byte("name"),
		Timestamp: time.Now().UnixNano(),
		Value:     []byte("John Doe"),
	}
	
	err = lsm1.Put(cell)
	require.NoError(t, err)
	
	// Close without clean shutdown (simulating crash)
	lsm1.Close()
	
	// Create new LSM tree and recover
	lsm2, err := NewLSMTree(walPath)
	require.NoError(t, err)
	defer lsm2.Close()
	
	err = lsm2.Recover()
	require.NoError(t, err)
	
	// Verify data is recovered (use same timestamp or later)
	recovered, err := lsm2.Get(cell.RowKey, cell.ColFamily, string(cell.ColQual), cell.Timestamp+1)
	require.NoError(t, err)
	assert.Equal(t, cell.Value, recovered.Value)
}

func BenchmarkLSMTreePut(b *testing.B) {
	walPath := "/tmp/bench_lsm_put.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(b, err)
	defer lsm.Close()
	
	timestamp := time.Now().UnixNano()
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			cell := &Cell{
				RowKey:    []byte(fmt.Sprintf("user%09d", i)),
				ColFamily: "profile",
				ColQual:   []byte("name"),
				Timestamp: timestamp,
				Value:     []byte(fmt.Sprintf("User %d", i)),
			}
			
			lsm.Put(cell)
			i++
		}
	})
}

func BenchmarkLSMTreeGet(b *testing.B) {
	walPath := "/tmp/bench_lsm_get.wal"
	defer os.Remove(walPath)
	
	lsm, err := NewLSMTree(walPath)
	require.NoError(b, err)
	defer lsm.Close()
	
	// Pre-populate with data
	timestamp := time.Now().UnixNano()
	for i := 0; i < 10000; i++ {
		cell := &Cell{
			RowKey:    []byte(fmt.Sprintf("user%09d", i)),
			ColFamily: "profile",
			ColQual:   []byte("name"),
			Timestamp: timestamp,
			Value:     []byte(fmt.Sprintf("User %d", i)),
		}
		lsm.Put(cell)
	}
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("user%09d", i%10000)
			lsm.Get([]byte(key), "profile", "name", timestamp)
			i++
		}
	})
}