package master

import (
	"context"
	"time"
	
	pb "github.com/liamzebedee/cryptobigtable/proto"
)

// GRPCWrapper wraps the Master to implement the gRPC interface
type GRPCWrapper struct {
	pb.UnimplementedMasterServiceServer
	master *Master
}

// NewGRPCWrapper creates a new gRPC wrapper for the master
func NewGRPCWrapper(m *Master) *GRPCWrapper {
	return &GRPCWrapper{master: m}
}

func (w *GRPCWrapper) GetClusterStatus(ctx context.Context, req *pb.GetClusterStatusRequest) (*pb.GetClusterStatusResponse, error) {
	w.master.mu.RLock()
	defer w.master.mu.RUnlock()
	
	servers := make([]*pb.TabletServerInfo, 0)
	activeServers := int32(0)
	
	for _, server := range w.master.tabletServers {
		tabletIds := make([]string, 0, len(server.Tablets))
		for _, tabletId := range server.Tablets {
			tabletIds = append(tabletIds, tabletId)
		}
		
		servers = append(servers, &pb.TabletServerInfo{
			ServerId:  server.ID,
			Address:   server.Address,
			Status:    pb.ServerStatus_SERVER_STATUS_ACTIVE,
			TabletIds: tabletIds,
		})
		activeServers++
	}
	
	return &pb.GetClusterStatusResponse{
		MasterId:       w.master.id,
		TabletCount:    int32(len(w.master.tablets)),
		ServerCount:    int32(len(w.master.tabletServers)),
		ActiveServers:  activeServers,
		TotalSizeBytes: 0,
		Servers:        servers,
	}, nil
}

func (w *GRPCWrapper) GetTabletLocation(ctx context.Context, req *pb.GetTabletLocationRequest) (*pb.GetTabletLocationResponse, error) {
	w.master.mu.RLock()
	defer w.master.mu.RUnlock()
	
	// Simple implementation - find tablet that contains this row
	for _, tablet := range w.master.tablets {
		if string(tablet.StartKey) <= string(req.RowKey) && (len(tablet.EndKey) == 0 || string(req.RowKey) < string(tablet.EndKey)) {
			return &pb.GetTabletLocationResponse{
				TabletId: tablet.ID,
				ServerId: tablet.Server,
			}, nil
		}
	}
	
	return nil, nil
}

func (w *GRPCWrapper) RegisterTabletServer(ctx context.Context, req *pb.RegisterTabletServerRequest) (*pb.RegisterTabletServerResponse, error) {
	err := w.master.RegisterTabletServer(req.ServerId, req.Address)
	if err != nil {
		return &pb.RegisterTabletServerResponse{
			Success: false,
		}, nil
	}
	
	return &pb.RegisterTabletServerResponse{
		Success: true,
	}, nil
}

func (w *GRPCWrapper) UnregisterTabletServer(ctx context.Context, req *pb.UnregisterTabletServerRequest) (*pb.UnregisterTabletServerResponse, error) {
	err := w.master.UnregisterTabletServer(req.ServerId)
	if err != nil {
		return &pb.UnregisterTabletServerResponse{
			Success: false,
		}, nil
	}
	
	return &pb.UnregisterTabletServerResponse{
		Success: true,
	}, nil
}

func (w *GRPCWrapper) SendHeartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	// Update heartbeat for the server
	w.master.mu.Lock()
	if server, exists := w.master.tabletServers[req.ServerId]; exists {
		server.LastHeartbeat = time.Now()
	}
	w.master.mu.Unlock()
	
	return &pb.HeartbeatResponse{
		Success: true,
	}, nil
}

func (w *GRPCWrapper) TriggerLoadBalancing(ctx context.Context, req *pb.TriggerLoadBalancingRequest) (*pb.TriggerLoadBalancingResponse, error) {
	// Simple trigger - just return success
	return &pb.TriggerLoadBalancingResponse{
		Success: true,
	}, nil
}

// GetTabletList returns detailed information about all tablets
func (w *GRPCWrapper) GetTabletList() []*pb.TabletInfo {
	w.master.mu.RLock()
	defer w.master.mu.RUnlock()
	
	tablets := make([]*pb.TabletInfo, 0, len(w.master.tablets))
	for _, tablet := range w.master.tablets {
		tablets = append(tablets, &pb.TabletInfo{
			TabletId:    tablet.ID,
			TableName:   "default", // Use default table name for now
			StartKey:    tablet.StartKey,
			EndKey:      tablet.EndKey,
			ServerId:    tablet.Server,
			SizeBytes:   tablet.Size,
			Status:      convertTabletStatus(tablet.Status),
			AccessCount: tablet.AccessCount,
		})
	}
	
	return tablets
}

// convertTabletStatus converts internal tablet status to protobuf status
func convertTabletStatus(status TabletStatus) pb.TabletStatus {
	switch status {
	case TabletStatusActive:
		return pb.TabletStatus_TABLET_STATUS_ACTIVE
	case TabletStatusSplitting:
		return pb.TabletStatus_TABLET_STATUS_SPLITTING
	case TabletStatusMerging:
		return pb.TabletStatus_TABLET_STATUS_MERGING
	case TabletStatusUnassigned:
		return pb.TabletStatus_TABLET_STATUS_UNASSIGNED
	case TabletStatusOffline:
		return pb.TabletStatus_TABLET_STATUS_OFFLINE
	default:
		return pb.TabletStatus_TABLET_STATUS_UNASSIGNED
	}
}