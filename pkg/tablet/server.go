package tablet

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/storage/lsm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TabletServer manages multiple tablets and serves client requests
type TabletServer struct {
	id       string
	address  string
	tablets  map[string]*Tablet
	mu       sync.RWMutex
	grpcServer *grpc.Server
	
	// Load balancing metrics
	totalRequests  int64
	totalDataSize  int64
	
	// Configuration
	maxTablets     int
	
	// Master communication
	masterAddr     string
	masterClient   pb.MasterServiceClient
	heartbeatInterval time.Duration
	
	// Shutdown
	shutdown chan struct{}
	wg       sync.WaitGroup
}

// TabletServerConfig holds configuration for tablet server
type TabletServerConfig struct {
	ID                string
	Address           string
	MasterAddress     string
	MaxTablets        int
	HeartbeatInterval time.Duration
	DataDir           string
}

// NewTabletServer creates a new tablet server instance
func NewTabletServer(config TabletServerConfig) *TabletServer {
	return &TabletServer{
		id:                config.ID,
		address:           config.Address,
		tablets:           make(map[string]*Tablet),
		maxTablets:        config.MaxTablets,
		masterAddr:        config.MasterAddress,
		heartbeatInterval: config.HeartbeatInterval,
		shutdown:          make(chan struct{}),
	}
}

// Start begins serving tablet server operations
func (ts *TabletServer) Start() error {
	// Connect to master server
	conn, err := grpc.NewClient(ts.masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to master: %v", err)
	}
	ts.masterClient = pb.NewMasterServiceClient(conn)
	
	// Register with master
	if err := ts.registerWithMaster(); err != nil {
		return fmt.Errorf("failed to register with master: %v", err)
	}
	
	// Start gRPC server
	lis, err := net.Listen("tcp", ts.address)
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	
	ts.grpcServer = grpc.NewServer()
	// Register tablet server service here when we have the protobuf definitions
	
	ts.wg.Add(1)
	go func() {
		defer ts.wg.Done()
		if err := ts.grpcServer.Serve(lis); err != nil {
			fmt.Printf("gRPC server error: %v\n", err)
		}
	}()
	
	// Start heartbeat to master
	ts.wg.Add(1)
	go ts.heartbeatLoop()
	
	// Start tablet split monitoring
	ts.wg.Add(1)
	go ts.tabletMonitorLoop()
	
	return nil
}

// Stop gracefully shuts down the tablet server
func (ts *TabletServer) Stop() error {
	close(ts.shutdown)
	
	// Stop gRPC server
	if ts.grpcServer != nil {
		ts.grpcServer.GracefulStop()
	}
	
	// Close all tablets
	ts.mu.Lock()
	for _, tablet := range ts.tablets {
		tablet.Close()
	}
	ts.mu.Unlock()
	
	ts.wg.Wait()
	return nil
}

// AssignTablet assigns a new tablet to this server
func (ts *TabletServer) AssignTablet(tablet *Tablet) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	
	if len(ts.tablets) >= ts.maxTablets {
		return fmt.Errorf("tablet server at capacity: %d/%d tablets", len(ts.tablets), ts.maxTablets)
	}
	
	ts.tablets[tablet.ID()] = tablet
	tablet.SetServer(ts.id)
	
	fmt.Printf("Tablet %s assigned to server %s\n", tablet.ID(), ts.id)
	return nil
}

// UnassignTablet removes a tablet from this server
func (ts *TabletServer) UnassignTablet(tabletID string) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	
	tablet, exists := ts.tablets[tabletID]
	if !exists {
		return fmt.Errorf("tablet %s not found on server %s", tabletID, ts.id)
	}
	
	// Close the tablet
	if err := tablet.Close(); err != nil {
		return err
	}
	
	delete(ts.tablets, tabletID)
	fmt.Printf("Tablet %s unassigned from server %s\n", tabletID, ts.id)
	return nil
}

// Put handles a put request for a specific tablet
func (ts *TabletServer) Put(ctx context.Context, tabletID string, cell *lsm.Cell) error {
	ts.mu.RLock()
	tablet, exists := ts.tablets[tabletID]
	ts.mu.RUnlock()
	
	if !exists {
		return fmt.Errorf("tablet %s not found on server %s", tabletID, ts.id)
	}
	
	ts.totalRequests++
	return tablet.Put(cell)
}

// Get handles a get request for a specific tablet
func (ts *TabletServer) Get(ctx context.Context, tabletID string, rowKey []byte, 
	colFamily, colQual string, timestamp int64) (*lsm.Cell, error) {
	
	ts.mu.RLock()
	tablet, exists := ts.tablets[tabletID]
	ts.mu.RUnlock()
	
	if !exists {
		return nil, fmt.Errorf("tablet %s not found on server %s", tabletID, ts.id)
	}
	
	ts.totalRequests++
	return tablet.Get(rowKey, colFamily, colQual, timestamp)
}

// Scan handles a scan request for a specific tablet
func (ts *TabletServer) Scan(ctx context.Context, tabletID string, startKey, endKey []byte) (*lsm.Scanner, error) {
	ts.mu.RLock()
	tablet, exists := ts.tablets[tabletID]
	ts.mu.RUnlock()
	
	if !exists {
		return nil, fmt.Errorf("tablet %s not found on server %s", tabletID, ts.id)
	}
	
	ts.totalRequests++
	return tablet.Scan(startKey, endKey), nil
}

// GetTabletMetadata returns metadata for all tablets on this server
func (ts *TabletServer) GetTabletMetadata() []*TabletMetadata {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	
	metadata := make([]*TabletMetadata, 0, len(ts.tablets))
	for _, tablet := range ts.tablets {
		metadata = append(metadata, tablet.GetMetadata())
	}
	
	return metadata
}

// GetLoadStats returns load statistics for this server
func (ts *TabletServer) GetLoadStats() ServerLoadStats {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	
	var totalSize int64
	var totalAccess int64
	
	for _, tablet := range ts.tablets {
		totalSize += tablet.EstimatedSize()
		accessCount, _ := tablet.GetAccessStats()
		totalAccess += accessCount
	}
	
	return ServerLoadStats{
		ServerID:      ts.id,
		TabletCount:   len(ts.tablets),
		TotalSize:     totalSize,
		TotalRequests: ts.totalRequests,
		TotalAccess:   totalAccess,
	}
}

// heartbeatLoop sends periodic heartbeats to the master
func (ts *TabletServer) heartbeatLoop() {
	defer ts.wg.Done()
	
	ticker := time.NewTicker(ts.heartbeatInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ts.shutdown:
			return
		case <-ticker.C:
			if err := ts.sendHeartbeat(); err != nil {
				fmt.Printf("Heartbeat failed: %v\n", err)
			}
		}
	}
}

// registerWithMaster registers this tablet server with the master
func (ts *TabletServer) registerWithMaster() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	req := &pb.RegisterTabletServerRequest{
		ServerId:   ts.id,
		Address:    ts.address,
		MaxTablets: int32(ts.maxTablets),
	}
	
	resp, err := ts.masterClient.RegisterTabletServer(ctx, req)
	if err != nil {
		return fmt.Errorf("registration failed: %v", err)
	}
	
	if !resp.Success {
		return fmt.Errorf("registration rejected: %s", resp.ErrorMessage)
	}
	
	fmt.Printf("Tablet server %s successfully registered with master\n", ts.id)
	return nil
}

// sendHeartbeat sends a heartbeat message to the master
func (ts *TabletServer) sendHeartbeat() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	// Get current load stats
	loadStats := ts.GetLoadStats()
	
	// Get tablet metadata
	tabletMetadata := ts.GetTabletMetadata()
	
	// Convert tablet metadata to protobuf format
	pbTablets := make([]*pb.TabletInfo, len(tabletMetadata))
	for i, tablet := range tabletMetadata {
		pbTablets[i] = &pb.TabletInfo{
			TabletId:    tablet.ID,
			TableName:   "default", // Use default table name for now
			StartKey:    tablet.StartKey,
			EndKey:      tablet.EndKey,
			ServerId:    ts.id,
			SizeBytes:   tablet.Size,
			Status:      pb.TabletStatus_TABLET_STATUS_ACTIVE,
			AccessCount: 0, // We'll need to add this field to TabletMetadata later
		}
	}
	
	// Convert load stats to protobuf format
	pbLoadStats := &pb.LoadStats{
		ServerId:         ts.id,
		TabletCount:      int32(loadStats.TabletCount),
		TotalSizeBytes:   loadStats.TotalSize,
		TotalRequests:    loadStats.TotalRequests,
		TotalAccess:      loadStats.TotalAccess,
		CpuUsage:         0.5,  // Mock values
		MemoryUsage:      0.3,  // Mock values
	}
	
	req := &pb.HeartbeatRequest{
		ServerId:  ts.id,
		LoadStats: pbLoadStats,
		Tablets:   pbTablets,
	}
	
	resp, err := ts.masterClient.SendHeartbeat(ctx, req)
	if err != nil {
		return fmt.Errorf("heartbeat failed: %v", err)
	}
	
	if !resp.Success {
		return fmt.Errorf("heartbeat rejected")
	}
	
	fmt.Printf("Heartbeat from server %s: %d tablets, %d MB total\n", 
		ts.id, loadStats.TabletCount, loadStats.TotalSize/(1024*1024))
	
	return nil
}

// tabletMonitorLoop monitors tablets for split/merge opportunities
func (ts *TabletServer) tabletMonitorLoop() {
	defer ts.wg.Done()
	
	ticker := time.NewTicker(60 * time.Second) // Check every minute
	defer ticker.Stop()
	
	for {
		select {
		case <-ts.shutdown:
			return
		case <-ticker.C:
			ts.checkTabletSplits()
		}
	}
}

// checkTabletSplits checks if any tablets need to be split
func (ts *TabletServer) checkTabletSplits() {
	ts.mu.RLock()
	tabletsToCheck := make([]*Tablet, 0, len(ts.tablets))
	for _, tablet := range ts.tablets {
		tabletsToCheck = append(tabletsToCheck, tablet)
	}
	ts.mu.RUnlock()
	
	for _, tablet := range tabletsToCheck {
		if tablet.ShouldSplit() {
			ts.requestTabletSplit(tablet)
		}
	}
}

// requestTabletSplit requests the master to split a tablet
func (ts *TabletServer) requestTabletSplit(tablet *Tablet) {
	fmt.Printf("Requesting split for tablet %s (size: %d MB)\n", 
		tablet.ID(), tablet.EstimatedSize()/(1024*1024))
	
	// In a real implementation, this would make an RPC call to the master
	// The master would then coordinate the split operation
}

// handleTabletSplit actually performs the tablet split
func (ts *TabletServer) handleTabletSplit(tabletID string) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	
	tablet, exists := ts.tablets[tabletID]
	if !exists {
		return fmt.Errorf("tablet %s not found", tabletID)
	}
	
	// Perform the split
	splitResult, err := tablet.Split()
	if err != nil {
		return err
	}
	
	// Remove original tablet
	delete(ts.tablets, tabletID)
	tablet.Close()
	
	// Add new tablets
	ts.tablets[splitResult.LeftTablet.ID()] = splitResult.LeftTablet
	ts.tablets[splitResult.RightTablet.ID()] = splitResult.RightTablet
	
	fmt.Printf("Tablet %s split into %s and %s at key %s\n", 
		tabletID, splitResult.LeftTablet.ID(), splitResult.RightTablet.ID(), 
		string(splitResult.SplitKey))
	
	return nil
}

// ID returns the tablet server identifier
func (ts *TabletServer) ID() string {
	return ts.id
}

// Address returns the tablet server address
func (ts *TabletServer) Address() string {
	return ts.address
}

// ServerLoadStats contains load information about a tablet server
type ServerLoadStats struct {
	ServerID      string
	TabletCount   int
	TotalSize     int64
	TotalRequests int64
	TotalAccess   int64
}