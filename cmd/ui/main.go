package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/liamzebedee/cryptobigtable/pkg/ui/handlers"
	"github.com/liamzebedee/cryptobigtable/pkg/ui/middleware"
	"github.com/liamzebedee/cryptobigtable/pkg/ui/websocket"
)

func main() {
	var (
		port       = flag.String("port", "8090", "Web UI port")
		masterAddr = flag.String("master", "localhost:8080", "Master server address")
		title      = flag.String("title", "CryptoBigTable", "UI title")
	)
	flag.Parse()

	log.Printf("🌐 Starting CryptoBigTable Web UI on port %s", *port)
	log.Printf("📡 Connecting to master at %s", *masterAddr)

	// Initialize handlers
	handlerConfig := &handlers.Config{
		MasterAddress: *masterAddr,
		Title:         *title,
	}

	h, err := handlers.NewHandlers(handlerConfig)
	if err != nil {
		log.Fatalf("Failed to initialize handlers: %v", err)
	}

	// Initialize WebSocket hub for real-time updates
	wsHub := websocket.NewHub()
	go wsHub.Run()

	// Set up routes
	mux := http.NewServeMux()

	// Static files
	mux.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.Dir("web/static/"))))

	// API endpoints
	mux.HandleFunc("/api/cluster/status", h.GetClusterStatus)
	mux.HandleFunc("/api/cluster/servers", h.GetServers)
	mux.HandleFunc("/api/cluster/tablets", h.GetTablets)
	mux.HandleFunc("/api/cluster/metrics", h.GetMetrics)
	mux.HandleFunc("/api/data/read", h.ReadData)
	mux.HandleFunc("/api/data/write", h.WriteData)
	mux.HandleFunc("/api/data/scan", h.ScanData)
	mux.HandleFunc("/api/admin/rebalance", h.TriggerRebalance)
	
	// Tablet-specific API endpoints (expected by frontend)
	mux.HandleFunc("/api/tablets/list", h.GetTablets)
	mux.HandleFunc("/api/tablets/details", h.GetTabletDetails)
	mux.HandleFunc("/api/tablets/split", h.SplitTablet)
	mux.HandleFunc("/api/tablets/move", h.MoveTablet)
	mux.HandleFunc("/api/tablets/create", h.CreateTablet)

	// WebSocket endpoint for real-time updates
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		websocket.HandleWebSocket(wsHub, w, r)
	})

	// Web pages
	mux.HandleFunc("/", h.Dashboard)
	mux.HandleFunc("/cluster", h.ClusterView)
	mux.HandleFunc("/data", h.DataView)
	mux.HandleFunc("/tablets", h.TabletsView)
	mux.HandleFunc("/servers", h.ServersView)
	mux.HandleFunc("/monitor", h.MonitorView)

	// Apply middleware
	handler := middleware.CORS(middleware.Logging(mux))

	// Start server
	server := &http.Server{
		Addr:    ":" + *port,
		Handler: handler,
	}

	// Graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan

		log.Println("🛑 Shutting down web UI...")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := server.Shutdown(ctx); err != nil {
			log.Printf("Server shutdown error: %v", err)
		}
		os.Exit(0)
	}()

	log.Printf("🎉 Web UI started! Open http://localhost:%s", *port)
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("Server failed: %v", err)
	}
}