package handlers

import (
	"context"
	"encoding/json"
	"html/template"
	"log"
	"net/http"
	"strconv"
	"time"

	pb "github.com/liamzebedee/cryptobigtable/proto"
	"github.com/liamzebedee/cryptobigtable/pkg/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Config struct {
	MasterAddress string
	Title         string
}

type Handlers struct {
	config         *Config
	masterClient   pb.MasterServiceClient
	bigtableClient *server.BigtableClient
	templates      map[string]*template.Template
}

type TabletStats struct {
	TotalTablets     int
	ActiveTablets    int
	LoadingTablets   int
	SplittingTablets int
	UnloadedTablets  int
}

type DashboardData struct {
	Title         string
	ClusterStatus *pb.GetClusterStatusResponse
	Timestamp     string
	TabletStats   TabletStats
	Servers       []interface{}
	Tablets       []interface{}
}

type ClusterData struct {
	Title   string
	Servers []*pb.TabletServerInfo
	Tablets []*pb.TabletInfo
}

type DataEntry struct {
	RowKey        string `json:"row_key"`
	ColumnFamily  string `json:"column_family"`
	ColumnQualifier string `json:"column_qualifier"`
	Value         string `json:"value"`
	Timestamp     int64  `json:"timestamp"`
}

func NewHandlers(config *Config) (*Handlers, error) {
	// Connect to master server
	conn, err := grpc.NewClient(config.MasterAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	masterClient := pb.NewMasterServiceClient(conn)

	// Connect to Bigtable service
	bigtableClient, err := server.NewBigtableClient(config.MasterAddress)
	if err != nil {
		return nil, err
	}

	// Load templates individually to avoid block name conflicts
	templateMap := make(map[string]*template.Template)
	templateNames := []string{"dashboard", "cluster", "data", "tablets", "servers", "monitor"}
	
	for _, name := range templateNames {
		tmpl, err := template.ParseFiles("web/templates/layout.html", "web/templates/"+name+".html")
		if err != nil {
			log.Printf("Warning: Could not load template %s: %v", name, err)
			templateMap[name] = template.New("default")
		} else {
			templateMap[name] = tmpl
		}
	}

	return &Handlers{
		config:         config,
		masterClient:   masterClient,
		bigtableClient: bigtableClient,
		templates:      templateMap,
	}, nil
}

// Dashboard displays the main dashboard
func (h *Handlers) Dashboard(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		log.Printf("Failed to get cluster status: %v", err)
		status = &pb.GetClusterStatusResponse{
			MasterId:      "unknown",
			TabletCount:   0,
			ServerCount:   0,
			ActiveServers: 0,
		}
	}

	data := DashboardData{
		Title:         h.config.Title,
		ClusterStatus: status,
		Timestamp:     time.Now().Format("2006-01-02 15:04:05"),
		TabletStats: TabletStats{
			TotalTablets:     int(status.TabletCount),
			ActiveTablets:    int(status.TabletCount),
			LoadingTablets:   0,
			SplittingTablets: 0,
			UnloadedTablets:  0,
		},
		Servers: []interface{}{},
		Tablets: []interface{}{},
	}

	if err := h.templates["dashboard"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// ClusterView shows detailed cluster information
func (h *Handlers) ClusterView(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		log.Printf("Failed to get cluster status: %v", err)
		status = &pb.GetClusterStatusResponse{
			MasterId:      "master-1",
			TabletCount:   0,
			ServerCount:   0,
			ActiveServers: 0,
		}
	}

	data := struct {
		Title         string
		ClusterStatus *pb.GetClusterStatusResponse
		TabletStats   TabletStats
		Servers       []interface{}
		Tablets       []interface{}
	}{
		Title:         h.config.Title + " - Cluster",
		ClusterStatus: status,
		TabletStats: TabletStats{
			TotalTablets:     int(status.TabletCount),
			ActiveTablets:    int(status.TabletCount),
			LoadingTablets:   0,
			SplittingTablets: 0,
			UnloadedTablets:  0,
		},
		Servers: []interface{}{},
		Tablets: []interface{}{},
	}

	if err := h.templates["cluster"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// DataView shows data management interface
func (h *Handlers) DataView(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Title       string
		TabletStats TabletStats
		Servers     []interface{}
		Tablets     []interface{}
	}{
		Title: h.config.Title + " - Data Management",
		TabletStats: TabletStats{
			TotalTablets:     1,
			ActiveTablets:    1,
			LoadingTablets:   0,
			SplittingTablets: 0,
			UnloadedTablets:  0,
		},
		Servers: []interface{}{},
		Tablets: []interface{}{},
	}

	if err := h.templates["data"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// TabletsView shows tablet information
func (h *Handlers) TabletsView(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		log.Printf("Failed to get cluster status: %v", err)
		status = &pb.GetClusterStatusResponse{
			MasterId:      "unknown",
			TabletCount:   0,
			ServerCount:   0,
			ActiveServers: 0,
		}
	}

	data := struct {
		Title        string
		TabletStats  struct {
			TotalTablets     int
			ActiveTablets    int
			LoadingTablets   int
			SplittingTablets int
			UnloadedTablets  int
		}
		Tablets []interface{}
		Servers []interface{}
	}{
		Title: h.config.Title + " - Tablets",
	}

	// Set actual values from cluster status
	data.TabletStats.TotalTablets = int(status.TabletCount)
	data.TabletStats.ActiveTablets = int(status.TabletCount) // All tablets are active for now
	data.TabletStats.LoadingTablets = 0
	data.TabletStats.SplittingTablets = 0
	data.TabletStats.UnloadedTablets = 0

	// Build tablet list for template rendering (same logic as GetTablets API)
	tablets := []interface{}{}
	if status.TabletCount > 0 {
		for i := int32(0); i < status.TabletCount; i++ {
			tablet := map[string]interface{}{
				"TabletId":    "root-tablet",
				"TableName":   "default",
				"StartKey":    "",
				"EndKey":      "",
				"ServerId":    "",
				"Status":      "active",
				"SizeBytes":   0,
				"AccessCount": 0,
			}
			
			// Try to find which server hosts this tablet
			for _, server := range status.Servers {
				if len(server.TabletIds) > int(i) && i == 0 { // Root tablet
					tablet["ServerId"] = server.ServerId
					break
				}
			}
			
			tablets = append(tablets, tablet)
		}
	}
	data.Tablets = tablets

	if err := h.templates["tablets"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// ServersView shows server information
func (h *Handlers) ServersView(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Title       string
		ServerStats struct {
			TotalServers  int
			ActiveServers int
			TabletServers int
			MasterServers int
		}
		TabletStats TabletStats
		Servers     []interface{}
		Tablets     []interface{}
	}{
		Title: h.config.Title + " - Servers",
		TabletStats: TabletStats{
			TotalTablets:     1,
			ActiveTablets:    1,
			LoadingTablets:   0,
			SplittingTablets: 0,
			UnloadedTablets:  0,
		},
		Tablets: []interface{}{},
	}

	// Set default values
	data.ServerStats.TotalServers = 3
	data.ServerStats.ActiveServers = 3
	data.ServerStats.TabletServers = 3
	data.ServerStats.MasterServers = 1

	if err := h.templates["servers"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// MonitorView shows real-time monitoring
func (h *Handlers) MonitorView(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Title       string
		TabletStats TabletStats
		Servers     []interface{}
		Tablets     []interface{}
	}{
		Title: h.config.Title + " - Real-time Monitor",
		TabletStats: TabletStats{
			TotalTablets:     1,
			ActiveTablets:    1,
			LoadingTablets:   0,
			SplittingTablets: 0,
			UnloadedTablets:  0,
		},
		Servers: []interface{}{},
		Tablets: []interface{}{},
	}

	if err := h.templates["monitor"].ExecuteTemplate(w, "layout.html", data); err != nil {
		log.Printf("Template error: %v", err)
		h.renderJSON(w, data)
	}
}

// API Endpoints

// GetClusterStatus returns cluster status as JSON
func (h *Handlers) GetClusterStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	h.renderJSON(w, status)
}

// GetServers returns server information
func (h *Handlers) GetServers(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	h.renderJSON(w, status.Servers)
}

// GetTablets returns tablet information
func (h *Handlers) GetTablets(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Build tablet list from server information and tablet assignments
	tablets := []*pb.TabletInfo{}
	
	// For now, create mock tablet data based on what we know from the cluster status
	if status.TabletCount > 0 {
		// Create a tablet entry for each tablet we know exists
		for i := int32(0); i < status.TabletCount; i++ {
			tablet := &pb.TabletInfo{
				TabletId:    "root-tablet", // We know there's at least one tablet
				TableName:   "default",
				StartKey:    []byte{},
				EndKey:      []byte{},
				ServerId:    "", // Will be assigned by master
				SizeBytes:   0,
				Status:      pb.TabletStatus_TABLET_STATUS_ACTIVE,
				AccessCount: 0,
			}
			
			// Try to find which server hosts this tablet
			for _, server := range status.Servers {
				if len(server.TabletIds) > int(i) && i == 0 { // Root tablet
					tablet.ServerId = server.ServerId
					break
				}
			}
			
			tablets = append(tablets, tablet)
		}
	}

	h.renderJSON(w, tablets)
}

// GetMetrics returns cluster metrics
func (h *Handlers) GetMetrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, err := h.masterClient.GetClusterStatus(ctx, &pb.GetClusterStatusRequest{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	metrics := map[string]interface{}{
		"tablet_count":    status.TabletCount,
		"server_count":    status.ServerCount,
		"active_servers":  status.ActiveServers,
		"total_size":      status.TotalSizeBytes,
		"timestamp":       time.Now().Unix(),
	}

	h.renderJSON(w, metrics)
}

// ReadData handles read requests
func (h *Handlers) ReadData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	tableName := r.URL.Query().Get("table")
	rowKey := r.URL.Query().Get("row_key")
	columnFamily := r.URL.Query().Get("column_family")

	if tableName == "" || rowKey == "" || columnFamily == "" {
		http.Error(w, "Missing required parameters", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	row, err := h.bigtableClient.ReadRow(ctx, tableName, []byte(rowKey), columnFamily)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Convert to DataEntry format
	entries := make([]DataEntry, len(row.Cells))
	for i, cell := range row.Cells {
		entries[i] = DataEntry{
			RowKey:          string(cell.RowKey),
			ColumnFamily:    cell.ColumnFamily,
			ColumnQualifier: string(cell.ColumnQualifier),
			Value:           string(cell.Value),
			Timestamp:       cell.Timestamp,
		}
	}

	h.renderJSON(w, entries)
}

// WriteData handles write requests
func (h *Handlers) WriteData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var data struct {
		Table           string `json:"table"`
		RowKey          string `json:"row_key"`
		ColumnFamily    string `json:"column_family"`
		ColumnQualifier string `json:"column_qualifier"`
		Value           string `json:"value"`
	}

	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cell := &pb.Cell{
		RowKey:          []byte(data.RowKey),
		ColumnFamily:    data.ColumnFamily,
		ColumnQualifier: []byte(data.ColumnQualifier),
		Timestamp:       time.Now().UnixNano(),
		Value:           []byte(data.Value),
	}

	err := h.bigtableClient.WriteRow(ctx, data.Table, []byte(data.RowKey), []*pb.Cell{cell})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	response := map[string]interface{}{
		"success": true,
		"message": "Data written successfully",
	}
	h.renderJSON(w, response)
}

// ScanData handles scan requests
func (h *Handlers) ScanData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	tableName := r.URL.Query().Get("table")
	startKey := r.URL.Query().Get("start_key")
	endKey := r.URL.Query().Get("end_key")
	limitStr := r.URL.Query().Get("limit")

	limit := 100 // Default limit
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil {
			limit = l
		}
	}

	if tableName == "" {
		http.Error(w, "Missing table parameter", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := h.bigtableClient.ScanRows(ctx, tableName, []byte(startKey), []byte(endKey))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Convert to DataEntry format and apply limit
	entries := []DataEntry{}
	for i, row := range rows {
		if i >= limit {
			break
		}
		for _, cell := range row.Cells {
			entries = append(entries, DataEntry{
				RowKey:          string(cell.RowKey),
				ColumnFamily:    cell.ColumnFamily,
				ColumnQualifier: string(cell.ColumnQualifier),
				Value:           string(cell.Value),
				Timestamp:       cell.Timestamp,
			})
		}
	}

	h.renderJSON(w, entries)
}

// TriggerRebalance triggers manual load balancing
func (h *Handlers) TriggerRebalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	response, err := h.masterClient.TriggerLoadBalancing(ctx, &pb.TriggerLoadBalancingRequest{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	h.renderJSON(w, response)
}

// GetTabletDetails returns detailed information about a specific tablet
func (h *Handlers) GetTabletDetails(w http.ResponseWriter, r *http.Request) {
	tabletId := r.URL.Query().Get("id")
	if tabletId == "" {
		http.Error(w, "Missing tablet ID", http.StatusBadRequest)
		return
	}

	// For now, return mock tablet details
	details := map[string]interface{}{
		"tablet_id":    tabletId,
		"table_name":   "default",
		"start_key":    "",
		"end_key":      "",
		"server_id":    "",
		"status":       "active",
		"size_bytes":   0,
		"access_count": 0,
		"created_at":   time.Now().Format("2006-01-02 15:04:05"),
		"last_update":  time.Now().Format("2006-01-02 15:04:05"),
	}

	h.renderJSON(w, details)
}

// SplitTablet handles tablet splitting requests
func (h *Handlers) SplitTablet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// TODO: Implement tablet splitting
	response := map[string]interface{}{
		"success": false,
		"message": "Tablet splitting not implemented yet",
	}
	h.renderJSON(w, response)
}

// MoveTablet handles tablet movement requests
func (h *Handlers) MoveTablet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// TODO: Implement tablet movement
	response := map[string]interface{}{
		"success": false,
		"message": "Tablet movement not implemented yet",
	}
	h.renderJSON(w, response)
}

// CreateTablet handles tablet creation requests
func (h *Handlers) CreateTablet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// TODO: Implement tablet creation
	response := map[string]interface{}{
		"success": false,
		"message": "Tablet creation not implemented yet",
	}
	h.renderJSON(w, response)
}

// Helper method to render JSON responses
func (h *Handlers) renderJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("JSON encoding error: %v", err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
	}
}