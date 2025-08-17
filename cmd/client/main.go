package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/server"
)

func main() {
	var (
		serverAddr = flag.String("server", "localhost:8080", "Bigtable server address")
		operation  = flag.String("op", "write", "Operation: 'write', 'read', or 'scan'")
		tableName  = flag.String("table", "test", "Table name")
		rowKey     = flag.String("key", "user001", "Row key")
		value      = flag.String("value", "test-value", "Value to write")
	)
	flag.Parse()

	// Create client
	client, err := server.NewBigtableClient(*serverAddr)
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch *operation {
	case "write":
		err = performWrite(ctx, client, *tableName, *rowKey, *value)
	case "read":
		err = performRead(ctx, client, *tableName, *rowKey)
	case "scan":
		err = performScan(ctx, client, *tableName)
	default:
		log.Fatalf("Unknown operation: %s", *operation)
	}

	if err != nil {
		log.Fatalf("Operation failed: %v", err)
	}
}

func performWrite(ctx context.Context, client *server.BigtableClient, tableName, rowKey, value string) error {
	fmt.Printf("Writing to table=%s, key=%s, value=%s\n", tableName, rowKey, value)

	cell := &pb.Cell{
		RowKey:           []byte(rowKey),
		ColumnFamily:     "profile",
		ColumnQualifier:  []byte("name"),
		Timestamp:        time.Now().UnixNano(),
		Value:            []byte(value),
		Deleted:          false,
	}

	err := client.WriteRow(ctx, tableName, []byte(rowKey), []*pb.Cell{cell})
	if err != nil {
		return fmt.Errorf("write failed: %v", err)
	}

	fmt.Println("✅ Write successful!")
	return nil
}

func performRead(ctx context.Context, client *server.BigtableClient, tableName, rowKey string) error {
	fmt.Printf("Reading from table=%s, key=%s\n", tableName, rowKey)

	row, err := client.ReadRow(ctx, tableName, []byte(rowKey), "profile")
	if err != nil {
		return fmt.Errorf("read failed: %v", err)
	}

	fmt.Printf("✅ Read successful!\n")
	fmt.Printf("Row key: %s\n", string(row.RowKey))
	for i, cell := range row.Cells {
		fmt.Printf("  Cell %d: %s:%s = %s (ts: %d)\n", 
			i+1, cell.ColumnFamily, string(cell.ColumnQualifier), 
			string(cell.Value), cell.Timestamp)
	}
	return nil
}

func performScan(ctx context.Context, client *server.BigtableClient, tableName string) error {
	fmt.Printf("Scanning table=%s\n", tableName)

	rows, err := client.ScanRows(ctx, tableName, []byte("user000"), []byte("user999"))
	if err != nil {
		return fmt.Errorf("scan failed: %v", err)
	}

	fmt.Printf("✅ Scan successful! Found %d rows:\n", len(rows))
	for i, row := range rows {
		fmt.Printf("  Row %d: %s (%d cells)\n", i+1, string(row.RowKey), len(row.Cells))
		for j, cell := range row.Cells {
			fmt.Printf("    Cell %d: %s:%s = %s\n", 
				j+1, cell.ColumnFamily, string(cell.ColumnQualifier), string(cell.Value))
		}
	}
	return nil
}