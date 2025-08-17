package server

import (
	"context"
	"fmt"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/storage/lsm"
	"github.com/liamzebedee/cryptobigtable/pkg/tablet"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TabletServerGRPCServer implements the gRPC service for tablet servers
type TabletServerGRPCServer struct {
	pb.UnimplementedTabletServerServiceServer
	tabletServer *tablet.TabletServer
}

// NewTabletServerGRPCServer creates a new gRPC server for tablet servers
func NewTabletServerGRPCServer(ts *tablet.TabletServer) *TabletServerGRPCServer {
	return &TabletServerGRPCServer{
		tabletServer: ts,
	}
}

// ReadRow handles single row read requests
func (s *TabletServerGRPCServer) ReadRow(ctx context.Context, req *pb.ReadRowRequest) (*pb.ReadRowResponse, error) {
	// For now, we'll use the first tablet (in a real implementation, we'd route based on the row key)
	// This is a simplified implementation - normally the master would route to the correct tablet
	
	cell, err := s.tabletServer.Get(ctx, "tablet-id", req.RowKey, req.ColumnFamilies[0], string(req.ColumnQualifiers[0]), req.Timestamp)
	if err == lsm.ErrNotFound {
		return &pb.ReadRowResponse{
			Found: false,
		}, nil
	}
	if err != nil {
		return nil, err
	}

	// Convert LSM cell to protobuf cell
	pbCell := &pb.Cell{
		RowKey:           cell.RowKey,
		ColumnFamily:     cell.ColFamily,
		ColumnQualifier:  cell.ColQual,
		Timestamp:        cell.Timestamp,
		Value:            cell.Value,
		Deleted:          cell.Deleted,
	}

	row := &pb.Row{
		RowKey: req.RowKey,
		Cells:  []*pb.Cell{pbCell},
	}

	return &pb.ReadRowResponse{
		Row:   row,
		Found: true,
	}, nil
}

// ScanRows handles range scan requests
func (s *TabletServerGRPCServer) ScanRows(req *pb.ScanRowsRequest, stream pb.TabletServerService_ScanRowsServer) error {
	scanner, err := s.tabletServer.Scan(context.Background(), "tablet-id", req.StartKey, req.EndKey)
	if err != nil {
		return err
	}
	defer scanner.Close()

	count := 0
	for scanner.Valid() && (req.Limit == 0 || int32(count) < req.Limit) {
		cell := scanner.Current()
		
		// Convert LSM cell to protobuf
		pbCell := &pb.Cell{
			RowKey:           cell.RowKey,
			ColumnFamily:     cell.ColFamily,
			ColumnQualifier:  cell.ColQual,
			Timestamp:        cell.Timestamp,
			Value:            cell.Value,
			Deleted:          cell.Deleted,
		}

		row := &pb.Row{
			RowKey: cell.RowKey,
			Cells:  []*pb.Cell{pbCell},
		}

		response := &pb.ScanRowsResponse{
			Row:     row,
			HasMore: true, // Simplified - would check if more rows exist
		}

		if err := stream.Send(response); err != nil {
			return err
		}

		scanner.Next()
		count++
	}

	return nil
}

// WriteRow handles single row write requests
func (s *TabletServerGRPCServer) WriteRow(ctx context.Context, req *pb.WriteRowRequest) (*pb.WriteRowResponse, error) {
	// Convert protobuf cells to LSM cells and write them
	for _, pbCell := range req.Cells {
		cell := &lsm.Cell{
			RowKey:    pbCell.RowKey,
			ColFamily: pbCell.ColumnFamily,
			ColQual:   pbCell.ColumnQualifier,
			Timestamp: pbCell.Timestamp,
			Value:     pbCell.Value,
			Deleted:   pbCell.Deleted,
		}

		err := s.tabletServer.Put(ctx, "tablet-id", cell)
		if err != nil {
			return &pb.WriteRowResponse{
				Success:      false,
				ErrorMessage: err.Error(),
			}, nil
		}
	}

	return &pb.WriteRowResponse{
		Success: true,
	}, nil
}

// AssignTablet handles tablet assignment from master
func (s *TabletServerGRPCServer) AssignTablet(ctx context.Context, req *pb.AssignTabletRequest) (*pb.AssignTabletResponse, error) {
	// Create a new tablet
	tablet, err := tablet.NewTablet(req.TabletId, req.StartKey, req.EndKey, req.WalPath)
	if err != nil {
		return &pb.AssignTabletResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	// Assign it to this server
	err = s.tabletServer.AssignTablet(tablet)
	if err != nil {
		return &pb.AssignTabletResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	return &pb.AssignTabletResponse{
		Success: true,
	}, nil
}

// UnassignTablet handles tablet unassignment from master
func (s *TabletServerGRPCServer) UnassignTablet(ctx context.Context, req *pb.UnassignTabletRequest) (*pb.UnassignTabletResponse, error) {
	err := s.tabletServer.UnassignTablet(req.TabletId)
	if err != nil {
		return &pb.UnassignTabletResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	return &pb.UnassignTabletResponse{
		Success: true,
	}, nil
}

// SplitTablet handles tablet splitting requests from master
func (s *TabletServerGRPCServer) SplitTablet(ctx context.Context, req *pb.SplitTabletRequest) (*pb.SplitTabletResponse, error) {
	// In a real implementation, this would perform the actual tablet split
	// For now, we'll return a simulated response
	
	// TODO: Implement actual tablet splitting
	err := fmt.Errorf("tablet splitting not implemented yet")
	
	return &pb.SplitTabletResponse{
		Success:      false,
		ErrorMessage: err.Error(),
	}, nil
}

// GetTabletStats returns statistics for all tablets on this server
func (s *TabletServerGRPCServer) GetTabletStats(ctx context.Context, req *pb.GetTabletStatsRequest) (*pb.GetTabletStatsResponse, error) {
	// Get tablet metadata from the server
	tabletMetadata := s.tabletServer.GetTabletMetadata()
	loadStats := s.tabletServer.GetLoadStats()

	// Convert to protobuf format
	pbTablets := make([]*pb.TabletInfo, len(tabletMetadata))
	for i, meta := range tabletMetadata {
		pbTablets[i] = &pb.TabletInfo{
			TabletId:    meta.ID,
			TableName:   "default", // Placeholder
			StartKey:    meta.StartKey,
			EndKey:      meta.EndKey,
			ServerId:    meta.Server,
			SizeBytes:   meta.Size,
			Status:      pb.TabletStatus_TABLET_STATUS_ACTIVE,
			CreateTime:  timestamppb.New(meta.CreateTime),
			LastUpdate:  timestamppb.New(meta.LastAccess),
			AccessCount: 0, // Placeholder
		}
	}

	pbLoadStats := &pb.LoadStats{
		ServerId:         loadStats.ServerID,
		TabletCount:      int32(loadStats.TabletCount),
		TotalSizeBytes:   loadStats.TotalSize,
		TotalRequests:    loadStats.TotalRequests,
		TotalAccess:      loadStats.TotalAccess,
		CpuUsage:         0.0, // Placeholder
		MemoryUsage:      0.0, // Placeholder
	}

	return &pb.GetTabletStatsResponse{
		Tablets:     pbTablets,
		ServerStats: pbLoadStats,
	}, nil
}