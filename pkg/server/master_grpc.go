package server

import (
	"context"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/master"
	"github.com/liamzebedee/cryptobigtable/pkg/tablet"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MasterGRPCServer implements the gRPC service for the master server
type MasterGRPCServer struct {
	pb.UnimplementedMasterServiceServer
	master *master.Master
}

// NewMasterGRPCServer creates a new gRPC server for the master
func NewMasterGRPCServer(m *master.Master) *MasterGRPCServer {
	return &MasterGRPCServer{
		master: m,
	}
}

// RegisterTabletServer handles tablet server registration
func (s *MasterGRPCServer) RegisterTabletServer(ctx context.Context, req *pb.RegisterTabletServerRequest) (*pb.RegisterTabletServerResponse, error) {
	err := s.master.RegisterTabletServer(req.ServerId, req.Address)
	if err != nil {
		return &pb.RegisterTabletServerResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	return &pb.RegisterTabletServerResponse{
		Success: true,
	}, nil
}

// UnregisterTabletServer handles tablet server unregistration
func (s *MasterGRPCServer) UnregisterTabletServer(ctx context.Context, req *pb.UnregisterTabletServerRequest) (*pb.UnregisterTabletServerResponse, error) {
	err := s.master.UnregisterTabletServer(req.ServerId)
	if err != nil {
		return &pb.UnregisterTabletServerResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	return &pb.UnregisterTabletServerResponse{
		Success: true,
	}, nil
}

// SendHeartbeat processes heartbeat from tablet servers
func (s *MasterGRPCServer) SendHeartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	// Convert protobuf load stats to internal type
	loadStats := tablet.ServerLoadStats{
		ServerID:      req.LoadStats.ServerId,
		TabletCount:   int(req.LoadStats.TabletCount),
		TotalSize:     req.LoadStats.TotalSizeBytes,
		TotalRequests: req.LoadStats.TotalRequests,
		TotalAccess:   req.LoadStats.TotalAccess,
	}

	// Convert protobuf tablet metadata to internal type
	tabletMetadata := make([]*tablet.TabletMetadata, len(req.Tablets))
	for i, t := range req.Tablets {
		tabletMetadata[i] = &tablet.TabletMetadata{
			ID:         t.TabletId,
			StartKey:   t.StartKey,
			EndKey:     t.EndKey,
			Size:       t.SizeBytes,
			Server:     req.ServerId,
			CreateTime: t.CreateTime.AsTime(),
			LastAccess: t.LastUpdate.AsTime(),
		}
	}

	err := s.master.ProcessHeartbeat(req.ServerId, loadStats, tabletMetadata)
	if err != nil {
		return &pb.HeartbeatResponse{
			Success: false,
		}, err
	}

	// TODO: Return tablet assignments and unload instructions
	return &pb.HeartbeatResponse{
		Success:     true,
		Assignments: []*pb.TabletAssignment{},
		TabletsToUnload: []string{},
	}, nil
}

// GetTabletLocation finds which server hosts a tablet for a given key
func (s *MasterGRPCServer) GetTabletLocation(ctx context.Context, req *pb.GetTabletLocationRequest) (*pb.GetTabletLocationResponse, error) {
	serverID, err := s.master.GetTabletLocation(req.RowKey)
	if err != nil {
		return &pb.GetTabletLocationResponse{
			Found: false,
		}, nil
	}

	// TODO: Get server address from master
	return &pb.GetTabletLocationResponse{
		ServerId:      serverID,
		ServerAddress: "localhost:8081", // Placeholder
		TabletId:      "tablet-id",      // Placeholder
		Found:         true,
	}, nil
}

// GetClusterStatus returns overall cluster status
func (s *MasterGRPCServer) GetClusterStatus(ctx context.Context, req *pb.GetClusterStatusRequest) (*pb.GetClusterStatusResponse, error) {
	status := s.master.GetClusterStatus()

	response := &pb.GetClusterStatusResponse{
		MasterId:       status.MasterID,
		TabletCount:    int32(status.TabletCount),
		ServerCount:    int32(status.ServerCount),
		ActiveServers:  int32(status.ActiveServers),
		TotalSizeBytes: status.TotalSize,
		Servers:        []*pb.TabletServerInfo{},
	}

	return response, nil
}

// TriggerLoadBalancing manually triggers load balancing
func (s *MasterGRPCServer) TriggerLoadBalancing(ctx context.Context, req *pb.TriggerLoadBalancingRequest) (*pb.TriggerLoadBalancingResponse, error) {
	// TODO: Implement manual load balancing trigger
	return &pb.TriggerLoadBalancingResponse{
		Success: true,
	}, nil
}

// Helper functions to convert between internal types and protobuf types
func convertTabletInfoToProto(t *master.TabletInfo) *pb.TabletInfo {
	return &pb.TabletInfo{
		TabletId:    t.ID,
		TableName:   "default", // Placeholder
		StartKey:    t.StartKey,
		EndKey:      t.EndKey,
		ServerId:    t.Server,
		SizeBytes:   t.Size,
		Status:      convertTabletStatusToProto(t.Status),
		CreateTime:  timestamppb.New(t.CreateTime),
		LastUpdate:  timestamppb.New(t.LastUpdate),
		AccessCount: t.AccessCount,
	}
}

func convertTabletStatusToProto(status master.TabletStatus) pb.TabletStatus {
	switch status {
	case master.TabletStatusActive:
		return pb.TabletStatus_TABLET_STATUS_ACTIVE
	case master.TabletStatusSplitting:
		return pb.TabletStatus_TABLET_STATUS_SPLITTING
	case master.TabletStatusMerging:
		return pb.TabletStatus_TABLET_STATUS_MERGING
	case master.TabletStatusUnassigned:
		return pb.TabletStatus_TABLET_STATUS_UNASSIGNED
	case master.TabletStatusOffline:
		return pb.TabletStatus_TABLET_STATUS_OFFLINE
	default:
		return pb.TabletStatus_TABLET_STATUS_UNASSIGNED
	}
}

func convertServerStatusToProto(status master.ServerStatus) pb.ServerStatus {
	switch status {
	case master.ServerStatusActive:
		return pb.ServerStatus_SERVER_STATUS_ACTIVE
	case master.ServerStatusFailed:
		return pb.ServerStatus_SERVER_STATUS_FAILED
	case master.ServerStatusDraining:
		return pb.ServerStatus_SERVER_STATUS_DRAINING
	default:
		return pb.ServerStatus_SERVER_STATUS_UNKNOWN
	}
}