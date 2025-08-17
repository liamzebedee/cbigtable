package master

import (
	"fmt"
	"net"
	"sync"
	"time"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/tablet"
	"google.golang.org/grpc"
)

// Master manages tablet assignment, load balancing, and coordinates the cluster
// Based on the Bigtable paper architecture
type Master struct {
	id           string
	address      string
	grpcServer   *grpc.Server
	
	// Tablet management
	tablets      map[string]*TabletInfo
	tabletServers map[string]*TabletServerInfo
	mu           sync.RWMutex
	
	// Lock service (Chubby replacement using etcd)
	lockService  LockService
	masterLock   Lock
	
	// Load balancing
	loadBalancer *LoadBalancer
	
	// Configuration
	tabletSizeThreshold int64 // 150MB default
	replicationFactor   int   // Number of replicas per tablet
	
	// Monitoring
	heartbeatTimeout time.Duration
	gcInterval       time.Duration
	
	// Shutdown
	shutdown chan struct{}
	wg       sync.WaitGroup
}

// TabletInfo contains metadata about a tablet
type TabletInfo struct {
	ID         string
	StartKey   []byte
	EndKey     []byte
	Server     string
	Size       int64
	Status     TabletStatus
	CreateTime time.Time
	LastUpdate time.Time
	AccessCount int64
}

// TabletServerInfo contains information about a tablet server
type TabletServerInfo struct {
	ID          string
	Address     string
	Status      ServerStatus
	LastHeartbeat time.Time
	LoadStats   tablet.ServerLoadStats
	Tablets     []string // List of tablet IDs
}

// TabletStatus represents the current state of a tablet
type TabletStatus int

const (
	TabletStatusActive TabletStatus = iota
	TabletStatusSplitting
	TabletStatusMerging
	TabletStatusUnassigned
	TabletStatusOffline
)

// ServerStatus represents the current state of a tablet server
type ServerStatus int

const (
	ServerStatusActive ServerStatus = iota
	ServerStatusFailed
	ServerStatusDraining
	ServerStatusUnknown
)

// MasterConfig holds configuration for the master server
type MasterConfig struct {
	ID                  string
	Address             string
	LockServiceAddress  string
	TabletSizeThreshold int64
	ReplicationFactor   int
	HeartbeatTimeout    time.Duration
	GCInterval          time.Duration
}

// NewMaster creates a new master server instance
func NewMaster(config MasterConfig) (*Master, error) {
	lockService, err := NewEtcdLockService(config.LockServiceAddress)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to lock service: %v", err)
	}
	
	master := &Master{
		id:                  config.ID,
		address:             config.Address,
		tablets:             make(map[string]*TabletInfo),
		tabletServers:       make(map[string]*TabletServerInfo),
		lockService:         lockService,
		tabletSizeThreshold: config.TabletSizeThreshold,
		replicationFactor:   config.ReplicationFactor,
		heartbeatTimeout:    config.HeartbeatTimeout,
		gcInterval:          config.GCInterval,
		shutdown:            make(chan struct{}),
	}
	
	master.loadBalancer = NewLoadBalancer(master)
	return master, nil
}

// Start begins master server operations
func (m *Master) Start() error {
	// Acquire master lock to ensure only one master is active
	masterLock, err := m.lockService.AcquireLock("/bigtable/master", 30*time.Second)
	if err != nil {
		return fmt.Errorf("failed to acquire master lock: %v", err)
	}
	m.masterLock = masterLock
	
	// Start gRPC server
	lis, err := net.Listen("tcp", m.address)
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	
	m.grpcServer = grpc.NewServer()
	// Register the MasterService using the wrapper
	grpcWrapper := NewGRPCWrapper(m)
	pb.RegisterMasterServiceServer(m.grpcServer, grpcWrapper)
	
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		if err := m.grpcServer.Serve(lis); err != nil {
			fmt.Printf("gRPC server error: %v\n", err)
		}
	}()
	
	// Start background tasks
	m.wg.Add(1)
	go m.heartbeatMonitor()
	
	m.wg.Add(1)
	go m.loadBalancingLoop()
	
	m.wg.Add(1)
	go m.garbageCollectionLoop()
	
	// Initialize with root tablet if none exist
	if err := m.initializeRootTablet(); err != nil {
		return fmt.Errorf("failed to initialize root tablet: %v", err)
	}
	
	fmt.Printf("Master server %s started on %s\n", m.id, m.address)
	return nil
}

// Stop gracefully shuts down the master server
func (m *Master) Stop() error {
	close(m.shutdown)
	
	// Stop gRPC server
	if m.grpcServer != nil {
		m.grpcServer.GracefulStop()
	}
	
	// Release master lock
	if m.masterLock != nil {
		m.lockService.ReleaseLock(m.masterLock)
	}
	
	m.wg.Wait()
	return nil
}

// RegisterTabletServer registers a new tablet server with the master
func (m *Master) RegisterTabletServer(serverID, address string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	serverInfo := &TabletServerInfo{
		ID:            serverID,
		Address:       address,
		Status:        ServerStatusActive,
		LastHeartbeat: time.Now(),
		Tablets:       make([]string, 0),
	}
	
	m.tabletServers[serverID] = serverInfo
	fmt.Printf("Tablet server %s registered at %s\n", serverID, address)
	
	// Trigger load balancing to assign tablets to new server
	go m.loadBalancer.RebalanceTablets()
	
	return nil
}

// UnregisterTabletServer removes a tablet server and reassigns its tablets
func (m *Master) UnregisterTabletServer(serverID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	serverInfo, exists := m.tabletServers[serverID]
	if !exists {
		return fmt.Errorf("tablet server %s not found", serverID)
	}
	
	// Mark server as failed
	serverInfo.Status = ServerStatusFailed
	
	// Reassign all tablets from this server
	for _, tabletID := range serverInfo.Tablets {
		if tabletInfo, exists := m.tablets[tabletID]; exists {
			tabletInfo.Status = TabletStatusUnassigned
			tabletInfo.Server = ""
		}
	}
	
	delete(m.tabletServers, serverID)
	fmt.Printf("Tablet server %s unregistered\n", serverID)
	
	// Trigger reassignment of orphaned tablets
	go m.reassignOrphanedTablets()
	
	return nil
}

// ProcessHeartbeat handles heartbeat from tablet servers
func (m *Master) ProcessHeartbeat(serverID string, loadStats tablet.ServerLoadStats, 
	tabletMetadata []*tablet.TabletMetadata) error {
	
	m.mu.Lock()
	defer m.mu.Unlock()
	
	serverInfo, exists := m.tabletServers[serverID]
	if !exists {
		return fmt.Errorf("unknown tablet server %s", serverID)
	}
	
	// Update server info
	serverInfo.LastHeartbeat = time.Now()
	serverInfo.LoadStats = loadStats
	serverInfo.Status = ServerStatusActive
	
	// Update tablet information
	serverInfo.Tablets = make([]string, 0, len(tabletMetadata))
	for _, tabletMeta := range tabletMetadata {
		serverInfo.Tablets = append(serverInfo.Tablets, tabletMeta.ID)
		
		// Update tablet info in master's view
		if tabletInfo, exists := m.tablets[tabletMeta.ID]; exists {
			tabletInfo.Size = tabletMeta.Size
			tabletInfo.LastUpdate = time.Now()
			tabletInfo.Server = serverID
			
			// Check if tablet needs splitting
			if tabletInfo.Size > m.tabletSizeThreshold {
				go m.splitTablet(tabletMeta.ID)
			}
		}
	}
	
	return nil
}

// AssignTablet assigns a tablet to the best available server
func (m *Master) AssignTablet(tabletID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	tabletInfo, exists := m.tablets[tabletID]
	if !exists {
		return fmt.Errorf("tablet %s not found", tabletID)
	}
	
	if tabletInfo.Status != TabletStatusUnassigned {
		return fmt.Errorf("tablet %s is not unassigned (status: %v)", tabletID, tabletInfo.Status)
	}
	
	// Find best server using load balancer
	bestServer := m.loadBalancer.SelectServer(tabletInfo)
	if bestServer == nil {
		return fmt.Errorf("no available servers for tablet %s", tabletID)
	}
	
	// Assign tablet to server
	tabletInfo.Server = bestServer.ID
	tabletInfo.Status = TabletStatusActive
	tabletInfo.LastUpdate = time.Now()
	
	// Update server's tablet list
	bestServer.Tablets = append(bestServer.Tablets, tabletID)
	
	fmt.Printf("Assigned tablet %s to server %s\n", tabletID, bestServer.ID)
	
	// TODO: Send RPC to tablet server to actually load the tablet
	
	return nil
}

// splitTablet initiates tablet splitting when size threshold is exceeded
func (m *Master) splitTablet(tabletID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	tabletInfo, exists := m.tablets[tabletID]
	if !exists {
		return fmt.Errorf("tablet %s not found", tabletID)
	}
	
	if tabletInfo.Status != TabletStatusActive {
		return fmt.Errorf("cannot split tablet %s in status %v", tabletID, tabletInfo.Status)
	}
	
	// Mark tablet as splitting
	tabletInfo.Status = TabletStatusSplitting
	
	fmt.Printf("Initiating split for tablet %s (size: %d MB)\n", 
		tabletID, tabletInfo.Size/(1024*1024))
	
	// TODO: Send RPC to tablet server to perform the actual split
	// For now, we simulate the split completion
	go func() {
		time.Sleep(5 * time.Second) // Simulate split time
		m.completeSplit(tabletID)
	}()
	
	return nil
}

// completeSplit handles the completion of a tablet split
func (m *Master) completeSplit(originalTabletID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	originalTablet, exists := m.tablets[originalTabletID]
	if !exists {
		fmt.Printf("Original tablet %s not found during split completion\n", originalTabletID)
		return
	}
	
	// Create two new tablets (simulated)
	leftTabletID := fmt.Sprintf("%s-left-%d", originalTabletID, time.Now().Unix())
	rightTabletID := fmt.Sprintf("%s-right-%d", originalTabletID, time.Now().Unix())
	
	// Calculate new key ranges (simplified)
	midKey := append(originalTablet.StartKey, 0x80) // Simple midpoint
	
	leftTablet := &TabletInfo{
		ID:         leftTabletID,
		StartKey:   originalTablet.StartKey,
		EndKey:     midKey,
		Server:     originalTablet.Server,
		Size:       originalTablet.Size / 2,
		Status:     TabletStatusActive,
		CreateTime: time.Now(),
		LastUpdate: time.Now(),
	}
	
	rightTablet := &TabletInfo{
		ID:         rightTabletID,
		StartKey:   midKey,
		EndKey:     originalTablet.EndKey,
		Server:     originalTablet.Server,
		Size:       originalTablet.Size / 2,
		Status:     TabletStatusActive,
		CreateTime: time.Now(),
		LastUpdate: time.Now(),
	}
	
	// Update tablet registry
	m.tablets[leftTabletID] = leftTablet
	m.tablets[rightTabletID] = rightTablet
	delete(m.tablets, originalTabletID)
	
	// Update server's tablet list
	if serverInfo, exists := m.tabletServers[originalTablet.Server]; exists {
		// Remove original tablet
		for i, tabletID := range serverInfo.Tablets {
			if tabletID == originalTabletID {
				serverInfo.Tablets = append(serverInfo.Tablets[:i], serverInfo.Tablets[i+1:]...)
				break
			}
		}
		// Add new tablets
		serverInfo.Tablets = append(serverInfo.Tablets, leftTabletID, rightTabletID)
	}
	
	fmt.Printf("Split completed: %s -> %s, %s\n", originalTabletID, leftTabletID, rightTabletID)
}

// initializeRootTablet creates the initial tablet covering all keys
func (m *Master) initializeRootTablet() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if len(m.tablets) > 0 {
		return nil // Already initialized
	}
	
	rootTablet := &TabletInfo{
		ID:         "root-tablet",
		StartKey:   nil, // Start of key space
		EndKey:     nil, // End of key space
		Server:     "",  // Unassigned initially
		Size:       0,
		Status:     TabletStatusUnassigned,
		CreateTime: time.Now(),
		LastUpdate: time.Now(),
	}
	
	m.tablets["root-tablet"] = rootTablet
	fmt.Printf("Root tablet initialized\n")
	
	return nil
}

// heartbeatMonitor monitors tablet server heartbeats
func (m *Master) heartbeatMonitor() {
	defer m.wg.Done()
	
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for {
		select {
		case <-m.shutdown:
			return
		case <-ticker.C:
			m.checkHeartbeats()
		}
	}
}

// checkHeartbeats identifies failed servers based on missed heartbeats
func (m *Master) checkHeartbeats() {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	now := time.Now()
	for serverID, serverInfo := range m.tabletServers {
		if now.Sub(serverInfo.LastHeartbeat) > m.heartbeatTimeout {
			fmt.Printf("Server %s missed heartbeat, marking as failed\n", serverID)
			serverInfo.Status = ServerStatusFailed
			
			// Mark all tablets on this server as unassigned
			for _, tabletID := range serverInfo.Tablets {
				if tabletInfo, exists := m.tablets[tabletID]; exists {
					tabletInfo.Status = TabletStatusUnassigned
					tabletInfo.Server = ""
				}
			}
			
			// Trigger reassignment
			go m.reassignOrphanedTablets()
		}
	}
}

// loadBalancingLoop periodically triggers load balancing
func (m *Master) loadBalancingLoop() {
	defer m.wg.Done()
	
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	
	for {
		select {
		case <-m.shutdown:
			return
		case <-ticker.C:
			m.loadBalancer.RebalanceTablets()
		}
	}
}

// garbageCollectionLoop periodically cleans up old metadata
func (m *Master) garbageCollectionLoop() {
	defer m.wg.Done()
	
	ticker := time.NewTicker(m.gcInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-m.shutdown:
			return
		case <-ticker.C:
			m.performGarbageCollection()
		}
	}
}

// performGarbageCollection removes stale metadata
func (m *Master) performGarbageCollection() {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	// Remove failed servers that have been offline for too long
	cutoff := time.Now().Add(-24 * time.Hour)
	for serverID, serverInfo := range m.tabletServers {
		if serverInfo.Status == ServerStatusFailed && serverInfo.LastHeartbeat.Before(cutoff) {
			delete(m.tabletServers, serverID)
			fmt.Printf("Garbage collected failed server %s\n", serverID)
		}
	}
}

// reassignOrphanedTablets finds and reassigns unassigned tablets
func (m *Master) reassignOrphanedTablets() {
	m.mu.RLock()
	orphanedTablets := make([]string, 0)
	for tabletID, tabletInfo := range m.tablets {
		if tabletInfo.Status == TabletStatusUnassigned {
			orphanedTablets = append(orphanedTablets, tabletID)
		}
	}
	m.mu.RUnlock()
	
	for _, tabletID := range orphanedTablets {
		if err := m.AssignTablet(tabletID); err != nil {
			fmt.Printf("Failed to reassign tablet %s: %v\n", tabletID, err)
		}
	}
}

// GetTabletLocation returns the server hosting a tablet for a given key
func (m *Master) GetTabletLocation(key []byte) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	// Find the tablet that contains this key
	for _, tabletInfo := range m.tablets {
		if m.keyInRange(key, tabletInfo.StartKey, tabletInfo.EndKey) {
			if tabletInfo.Status == TabletStatusActive && tabletInfo.Server != "" {
				return tabletInfo.Server, nil
			}
			return "", fmt.Errorf("tablet for key %s is not active", string(key))
		}
	}
	
	return "", fmt.Errorf("no tablet found for key %s", string(key))
}

// keyInRange checks if a key falls within the specified range
func (m *Master) keyInRange(key, startKey, endKey []byte) bool {
	// Check start boundary (inclusive)
	if startKey != nil && string(key) < string(startKey) {
		return false
	}
	
	// Check end boundary (exclusive)
	if endKey != nil && string(key) >= string(endKey) {
		return false
	}
	
	return true
}

// GetClusterStatus returns overall cluster status
func (m *Master) GetClusterStatus() ClusterStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	status := ClusterStatus{
		MasterID:      m.id,
		TabletCount:   len(m.tablets),
		ServerCount:   len(m.tabletServers),
		ActiveServers: 0,
		TotalSize:     0,
	}
	
	for _, serverInfo := range m.tabletServers {
		if serverInfo.Status == ServerStatusActive {
			status.ActiveServers++
		}
	}
	
	for _, tabletInfo := range m.tablets {
		status.TotalSize += tabletInfo.Size
	}
	
	return status
}

// ClusterStatus represents the overall state of the cluster
type ClusterStatus struct {
	MasterID      string
	TabletCount   int
	ServerCount   int
	ActiveServers int
	TotalSize     int64
}