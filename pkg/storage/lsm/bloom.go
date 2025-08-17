package lsm

import (
	"encoding/binary"
	"hash"
	"hash/fnv"
	"math"
)

// BloomFilter implements a space-efficient probabilistic data structure
// to test whether an element is in a set
type BloomFilter struct {
	bits   []uint64
	k      int     // Number of hash functions
	m      int     // Size of bit array
	n      int     // Number of elements added
	hasher hash.Hash64
}

// NewBloomFilter creates a new bloom filter
// n: expected number of elements
// p: desired false positive probability
func NewBloomFilter(n int, p float64) *BloomFilter {
	// Calculate optimal bit array size
	m := int(math.Ceil(-float64(n) * math.Log(p) / (math.Log(2) * math.Log(2))))
	
	// Calculate optimal number of hash functions
	k := int(math.Ceil(float64(m) * math.Log(2) / float64(n)))
	
	// Ensure m is a multiple of 64 for efficient storage
	m = ((m + 63) / 64) * 64
	
	return &BloomFilter{
		bits:   make([]uint64, m/64),
		k:      k,
		m:      m,
		hasher: fnv.New64a(),
	}
}

// Add inserts an element into the bloom filter
func (bf *BloomFilter) Add(data []byte) {
	h1, h2 := bf.hash(data)
	
	for i := 0; i < bf.k; i++ {
		// Double hashing: h1 + i*h2
		bit := (h1 + uint64(i)*h2) % uint64(bf.m)
		bf.setBit(bit)
	}
	
	bf.n++
}

// MayContain tests whether an element is in the set
// Returns false if definitely not in set, true if possibly in set
func (bf *BloomFilter) MayContain(data []byte) bool {
	h1, h2 := bf.hash(data)
	
	for i := 0; i < bf.k; i++ {
		bit := (h1 + uint64(i)*h2) % uint64(bf.m)
		if !bf.getBit(bit) {
			return false
		}
	}
	
	return true
}

// hash computes two hash values using double hashing technique
func (bf *BloomFilter) hash(data []byte) (uint64, uint64) {
	bf.hasher.Reset()
	bf.hasher.Write(data)
	h1 := bf.hasher.Sum64()
	
	// Second hash using a different seed
	bf.hasher.Reset()
	bf.hasher.Write([]byte{0x5a})
	bf.hasher.Write(data)
	h2 := bf.hasher.Sum64()
	
	return h1, h2
}

// setBit sets the bit at the given position
func (bf *BloomFilter) setBit(pos uint64) {
	wordIndex := pos / 64
	bitIndex := pos % 64
	bf.bits[wordIndex] |= 1 << bitIndex
}

// getBit gets the bit at the given position
func (bf *BloomFilter) getBit(pos uint64) bool {
	wordIndex := pos / 64
	bitIndex := pos % 64
	return (bf.bits[wordIndex] & (1 << bitIndex)) != 0
}

// FalsePositiveRate calculates the actual false positive rate
func (bf *BloomFilter) FalsePositiveRate() float64 {
	if bf.n == 0 {
		return 0
	}
	
	// Calculate the probability that a bit is still 0
	probBitZero := math.Pow(1.0-1.0/float64(bf.m), float64(bf.k*bf.n))
	
	// False positive rate
	return math.Pow(1.0-probBitZero, float64(bf.k))
}

// Size returns the size of the bloom filter in bytes
func (bf *BloomFilter) Size() int {
	return len(bf.bits) * 8
}

// Serialize converts the bloom filter to bytes for storage
func (bf *BloomFilter) Serialize() ([]byte, error) {
	// Header: k, m, n (12 bytes)
	header := make([]byte, 12)
	binary.LittleEndian.PutUint32(header[0:4], uint32(bf.k))
	binary.LittleEndian.PutUint32(header[4:8], uint32(bf.m))
	binary.LittleEndian.PutUint32(header[8:12], uint32(bf.n))
	
	// Bit array
	bitData := make([]byte, len(bf.bits)*8)
	for i, word := range bf.bits {
		binary.LittleEndian.PutUint64(bitData[i*8:(i+1)*8], word)
	}
	
	// Combine header and bit data
	result := make([]byte, len(header)+len(bitData))
	copy(result[0:], header)
	copy(result[len(header):], bitData)
	
	return result, nil
}

// Deserialize recreates a bloom filter from bytes
func DeserializeBloomFilter(data []byte) (*BloomFilter, error) {
	if len(data) < 12 {
		return nil, ErrCorruptedData
	}
	
	// Read header
	k := int(binary.LittleEndian.Uint32(data[0:4]))
	m := int(binary.LittleEndian.Uint32(data[4:8]))
	n := int(binary.LittleEndian.Uint32(data[8:12]))
	
	// Calculate expected bit array size
	expectedSize := (m / 64) * 8
	if len(data) != 12+expectedSize {
		return nil, ErrCorruptedData
	}
	
	// Read bit array
	bitData := data[12:]
	bits := make([]uint64, m/64)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(bitData[i*8 : (i+1)*8])
	}
	
	return &BloomFilter{
		bits:   bits,
		k:      k,
		m:      m,
		n:      n,
		hasher: fnv.New64a(),
	}, nil
}

// Clear resets the bloom filter
func (bf *BloomFilter) Clear() {
	for i := range bf.bits {
		bf.bits[i] = 0
	}
	bf.n = 0
}

// EstimatedCount returns an estimate of the number of unique elements added
func (bf *BloomFilter) EstimatedCount() int {
	// Count number of set bits
	setBits := 0
	for _, word := range bf.bits {
		setBits += popcount(word)
	}
	
	if setBits == 0 {
		return 0
	}
	
	// Estimate count using formula: -m * ln(1 - X/m) / k
	// where X is number of set bits
	x := float64(setBits)
	m := float64(bf.m)
	k := float64(bf.k)
	
	if x == m {
		return int(m * k / math.Log(2))
	}
	
	return int(-m * math.Log(1.0-x/m) / k)
}

// popcount counts the number of set bits in a uint64
func popcount(x uint64) int {
	count := 0
	for x != 0 {
		count++
		x &= x - 1 // Clear the lowest set bit
	}
	return count
}