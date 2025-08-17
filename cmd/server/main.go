package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/liamzebedee/cryptobigtable/pkg/master"
	"github.com/liamzebedee/cryptobigtable/pkg/tablet"
)

func main() {
	var (
		serverType    = flag.String("type", "tablet", "Server type: 'master' or 'tablet'")
		serverID      = flag.String("id", "", "Server ID")
		address       = flag.String("address", "", "Server address (host:port)")
		masterAddr    = flag.String("master", "", "Master server address")
		dataDir       = flag.String("data", "/tmp/bigtable", "Data directory")
		etcdAddr      = flag.String("etcd", "localhost:2379", "Etcd address for coordination")
		maxTablets    = flag.Int("max-tablets", 50, "Maximum tablets per server")
	)
	flag.Parse()

	if *serverID == "" {
		log.Fatal("Server ID is required (-id)")
	}

	if *address == "" {
		log.Fatal("Server address is required (-address)")
	}

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	switch *serverType {
	case "master":
		if err := runMaster(*serverID, *address, *etcdAddr); err != nil {
			log.Fatalf("Failed to start master server: %v", err)
		}
	case "tablet":
		if *masterAddr == "" {
			log.Fatal("Master address is required for tablet server (-master)")
		}
		if err := runTabletServer(*serverID, *address, *masterAddr, *dataDir, *maxTablets); err != nil {
			log.Fatalf("Failed to start tablet server: %v", err)
		}
	default:
		log.Fatalf("Unknown server type: %s (must be 'master' or 'tablet')", *serverType)
	}

	// Wait for shutdown signal
	<-sigChan
	log.Println("Received shutdown signal, gracefully stopping...")
}

func runMaster(serverID, address, etcdAddr string) error {
	config := master.MasterConfig{
		ID:                  serverID,
		Address:             address,
		LockServiceAddress:  etcdAddr,
		TabletSizeThreshold: 150 * 1024 * 1024, // 150MB
		ReplicationFactor:   1,                  // Single replica for now
		HeartbeatTimeout:    60 * time.Second,
		GCInterval:          1 * time.Hour,
	}

	masterServer, err := master.NewMaster(config)
	if err != nil {
		return fmt.Errorf("failed to create master: %v", err)
	}

	log.Printf("Starting master server %s on %s", serverID, address)
	
	if err := masterServer.Start(); err != nil {
		return fmt.Errorf("failed to start master: %v", err)
	}

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down master server...")
		if err := masterServer.Stop(); err != nil {
			log.Printf("Error stopping master: %v", err)
		}
		os.Exit(0)
	}()

	// Keep running
	select {}
}

func runTabletServer(serverID, address, masterAddr, dataDir string, maxTablets int) error {
	// Ensure data directory exists
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return fmt.Errorf("failed to create data directory: %v", err)
	}

	config := tablet.TabletServerConfig{
		ID:                serverID,
		Address:           address,
		MasterAddress:     masterAddr,
		MaxTablets:        maxTablets,
		HeartbeatInterval: 30 * time.Second,
		DataDir:           dataDir,
	}

	tabletServer := tablet.NewTabletServer(config)

	log.Printf("Starting tablet server %s on %s", serverID, address)
	
	if err := tabletServer.Start(); err != nil {
		return fmt.Errorf("failed to start tablet server: %v", err)
	}

	// Register with master
	// TODO: Implement actual registration RPC
	log.Printf("Tablet server %s started, registering with master at %s", serverID, masterAddr)

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down tablet server...")
		if err := tabletServer.Stop(); err != nil {
			log.Printf("Error stopping tablet server: %v", err)
		}
		os.Exit(0)
	}()

	// Keep running
	select {}
}