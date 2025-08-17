package server

import (
	"context"
	"fmt"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/master"
	"github.com/liamzebedee/cryptobigtable/pkg/storage/lsm"
	"google.golang.org/grpc"
)

// BigtableGRPCServer implements the main Bigtable service
// This acts as a proxy that routes requests to appropriate tablet servers
type BigtableGRPCServer struct {
	pb.UnimplementedBigtableServiceServer
	master *master.Master
}

// NewBigtableGRPCServer creates a new gRPC server for the Bigtable service
func NewBigtableGRPCServer(m *master.Master) *BigtableGRPCServer {
	return &BigtableGRPCServer{
		master: m,
	}
}

// ReadRow reads a single row from Bigtable
func (s *BigtableGRPCServer) ReadRow(ctx context.Context, req *pb.ReadRowRequest) (*pb.ReadRowResponse, error) {
	// Get tablet location for this row key
	serverID, err := s.master.GetTabletLocation(req.RowKey)
	if err != nil {
		return &pb.ReadRowResponse{
			Found: false,
		}, nil
	}

	// Get server address (in a real implementation, this would be stored in master)
	serverAddress := fmt.Sprintf("%s:8081", serverID) // Placeholder
	
	// Create gRPC connection to tablet server
	conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to tablet server: %v", err)
	}
	defer conn.Close()

	// Forward request to tablet server
	client := pb.NewTabletServerServiceClient(conn)
	return client.ReadRow(ctx, req)
}

// ScanRows performs a range scan across potentially multiple tablets
func (s *BigtableGRPCServer) ScanRows(req *pb.ScanRowsRequest, stream pb.BigtableService_ScanRowsServer) error {
	// In a real implementation, this would:
	// 1. Determine which tablets overlap with the scan range
	// 2. Connect to each tablet server
	// 3. Merge results from multiple tablet servers
	// 4. Return ordered results to client
	
	// For now, we'll route to a single tablet server (simplified)
	serverID, err := s.master.GetTabletLocation(req.StartKey)
	if err != nil {
		return fmt.Errorf("failed to find tablet for start key: %v", err)
	}

	serverAddress := fmt.Sprintf("%s:8081", serverID) // Placeholder
	
	conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
	if err != nil {
		return fmt.Errorf("failed to connect to tablet server: %v", err)
	}
	defer conn.Close()

	client := pb.NewTabletServerServiceClient(conn)
	scanStream, err := client.ScanRows(context.Background(), req)
	if err != nil {
		return err
	}

	// Forward stream responses
	for {
		response, err := scanStream.Recv()
		if err != nil {
			break
		}
		
		if err := stream.Send(response); err != nil {
			return err
		}
	}

	return nil
}

// WriteRow writes a single row to Bigtable
func (s *BigtableGRPCServer) WriteRow(ctx context.Context, req *pb.WriteRowRequest) (*pb.WriteRowResponse, error) {
	// Get tablet location for this row key
	serverID, err := s.master.GetTabletLocation(req.RowKey)
	if err != nil {
		return &pb.WriteRowResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("failed to find tablet: %v", err),
		}, nil
	}

	serverAddress := fmt.Sprintf("%s:8081", serverID) // Placeholder
	
	conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
	if err != nil {
		return &pb.WriteRowResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("failed to connect to tablet server: %v", err),
		}, nil
	}
	defer conn.Close()

	// Forward request to tablet server
	client := pb.NewTabletServerServiceClient(conn)
	return client.WriteRow(ctx, req)
}

// WriteBatch writes multiple rows in a batch
func (s *BigtableGRPCServer) WriteBatch(ctx context.Context, req *pb.WriteBatchRequest) (*pb.WriteBatchResponse, error) {
	// Group writes by tablet server
	writesByServer := make(map[string][]*pb.WriteRowRequest)
	
	for _, write := range req.Writes {
		serverID, err := s.master.GetTabletLocation(write.RowKey)
		if err != nil {
			continue // Skip failed lookups for now
		}
		
		writesByServer[serverID] = append(writesByServer[serverID], write)
	}

	// Execute writes on each server
	totalSuccessful := 0
	var errorMessages []string

	for serverID, writes := range writesByServer {
		serverAddress := fmt.Sprintf("%s:8081", serverID) // Placeholder
		
		conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
		if err != nil {
			errorMessages = append(errorMessages, fmt.Sprintf("failed to connect to %s: %v", serverID, err))
			continue
		}

		client := pb.NewTabletServerServiceClient(conn)
		
		// Send each write individually (could be optimized with server-side batching)
		for _, write := range writes {
			response, err := client.WriteRow(ctx, write)
			if err != nil || !response.Success {
				errorMessages = append(errorMessages, fmt.Sprintf("write failed: %v", err))
			} else {
				totalSuccessful++
			}
		}
		
		conn.Close()
	}

	return &pb.WriteBatchResponse{
		Success:          len(errorMessages) == 0,
		ErrorMessages:    errorMessages,
		SuccessfulWrites: int32(totalSuccessful),
	}, nil
}

// CreateTable creates a new table (simplified implementation)
func (s *BigtableGRPCServer) CreateTable(ctx context.Context, req *pb.CreateTableRequest) (*pb.CreateTableResponse, error) {
	// In a real implementation, this would:
	// 1. Create table metadata in master
	// 2. Create initial root tablet
	// 3. Assign tablet to a tablet server
	
	return &pb.CreateTableResponse{
		Success:      true,
		ErrorMessage: "",
	}, nil
}

// DeleteTable deletes a table and all its data
func (s *BigtableGRPCServer) DeleteTable(ctx context.Context, req *pb.DeleteTableRequest) (*pb.DeleteTableResponse, error) {
	// In a real implementation, this would:
	// 1. Find all tablets for the table
	// 2. Unassign tablets from servers
	// 3. Delete table metadata
	
	return &pb.DeleteTableResponse{
		Success:      true,
		ErrorMessage: "",
	}, nil
}

// BigtableClient provides a Go client for the Bigtable service
type BigtableClient struct {
	client pb.BigtableServiceClient
	conn   *grpc.ClientConn
}

// NewBigtableClient creates a new Bigtable client
func NewBigtableClient(address string) (*BigtableClient, error) {
	conn, err := grpc.Dial(address, grpc.WithInsecure())
	if err != nil {
		return nil, err
	}

	return &BigtableClient{
		client: pb.NewBigtableServiceClient(conn),
		conn:   conn,
	}, nil
}

// Close closes the client connection
func (c *BigtableClient) Close() error {
	return c.conn.Close()
}

// ReadRow reads a single row from Bigtable
func (c *BigtableClient) ReadRow(ctx context.Context, tableName string, rowKey []byte, columnFamily string) (*pb.Row, error) {
	req := &pb.ReadRowRequest{
		TableName:         tableName,
		RowKey:            rowKey,
		ColumnFamilies:    []string{columnFamily},
		ColumnQualifiers:  [][]byte{},
		Timestamp:         0, // Latest version
		MaxVersions:       1,
	}

	response, err := c.client.ReadRow(ctx, req)
	if err != nil {
		return nil, err
	}

	if !response.Found {
		return nil, lsm.ErrNotFound
	}

	return response.Row, nil
}

// WriteRow writes a single row to Bigtable
func (c *BigtableClient) WriteRow(ctx context.Context, tableName string, rowKey []byte, cells []*pb.Cell) error {
	req := &pb.WriteRowRequest{
		TableName: tableName,
		RowKey:    rowKey,
		Cells:     cells,
	}

	response, err := c.client.WriteRow(ctx, req)
	if err != nil {
		return err
	}

	if !response.Success {
		return fmt.Errorf("write failed: %s", response.ErrorMessage)
	}

	return nil
}

// ScanRows performs a range scan
func (c *BigtableClient) ScanRows(ctx context.Context, tableName string, startKey, endKey []byte) ([]*pb.Row, error) {
	req := &pb.ScanRowsRequest{
		TableName:       tableName,
		StartKey:        startKey,
		EndKey:          endKey,
		ColumnFamilies:  []string{},
		Limit:           0, // No limit
		Timestamp:       0, // Latest version
	}

	stream, err := c.client.ScanRows(ctx, req)
	if err != nil {
		return nil, err
	}

	var rows []*pb.Row
	for {
		response, err := stream.Recv()
		if err != nil {
			break
		}
		rows = append(rows, response.Row)
	}

	return rows, nil
}