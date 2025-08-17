package master

import (
	"sort"
	"sync"
)

// LoadBalancer manages tablet placement and migration for optimal cluster performance
// Implements the load balancing algorithms described in the Bigtable paper
type LoadBalancer struct {
	master *Master
	mu     sync.RWMutex
	
	// Balancing thresholds (as percentages)
	maxLoadThreshold float64 // 80% - trigger load shedding
	minLoadThreshold float64 // 20% - trigger tablet migration
	
	// Configuration
	rebalanceEnabled bool
}

// LoadMetrics captures server load characteristics
type LoadMetrics struct {
	ServerID        string
	TabletCount     int
	TotalSize       int64
	RequestRate     float64
	CPUUtilization  float64
	DiskUtilization float64
	NetworkIO       float64
	LoadScore       float64 // Composite load score
}

// NewLoadBalancer creates a new load balancer instance
func NewLoadBalancer(master *Master) *LoadBalancer {
	return &LoadBalancer{
		master:           master,
		maxLoadThreshold: 0.8, // 80%
		minLoadThreshold: 0.2, // 20%
		rebalanceEnabled: true,
	}
}

// SelectServer chooses the best server for a new tablet assignment
// Uses a combination of load factors as described in the Bigtable paper
func (lb *LoadBalancer) SelectServer(tablet *TabletInfo) *TabletServerInfo {
	lb.master.mu.RLock()
	defer lb.master.mu.RUnlock()
	
	if len(lb.master.tabletServers) == 0 {
		return nil
	}
	
	// Calculate load metrics for all active servers
	serverMetrics := make([]*LoadMetrics, 0)
	for _, server := range lb.master.tabletServers {
		if server.Status == ServerStatusActive {
			metrics := lb.calculateLoadMetrics(server)
			serverMetrics = append(serverMetrics, metrics)
		}
	}
	
	if len(serverMetrics) == 0 {
		return nil
	}
	
	// Sort by load score (ascending - lowest load first)
	sort.Slice(serverMetrics, func(i, j int) bool {
		return serverMetrics[i].LoadScore < serverMetrics[j].LoadScore
	})
	
	// Return the server with the lowest load
	bestServerID := serverMetrics[0].ServerID
	return lb.master.tabletServers[bestServerID]
}

// calculateLoadMetrics computes a composite load score for a server
func (lb *LoadBalancer) calculateLoadMetrics(server *TabletServerInfo) *LoadMetrics {
	metrics := &LoadMetrics{
		ServerID:    server.ID,
		TabletCount: len(server.Tablets),
		TotalSize:   server.LoadStats.TotalSize,
		RequestRate: float64(server.LoadStats.TotalRequests),
	}
	
	// Calculate composite load score
	// Weight factors based on Bigtable paper insights:
	// - Tablet count (30%): Number of tablets affects maintenance overhead
	// - Data size (40%): Storage capacity is often the primary constraint
	// - Request rate (30%): CPU and I/O load from serving requests
	
	// Normalize factors (simple approach - in production, use historical data)
	maxTablets := float64(100)  // Assumed max tablets per server
	maxSize := float64(500 * 1024 * 1024 * 1024) // 500GB max per server
	maxRequests := float64(100000) // 100k requests/sec max
	
	tabletFactor := float64(metrics.TabletCount) / maxTablets
	sizeFactor := float64(metrics.TotalSize) / maxSize
	requestFactor := metrics.RequestRate / maxRequests
	
	// Composite score (0.0 to 1.0, lower is better)
	metrics.LoadScore = 0.3*tabletFactor + 0.4*sizeFactor + 0.3*requestFactor
	
	return metrics
}

// RebalanceTablets performs cluster-wide load balancing
func (lb *LoadBalancer) RebalanceTablets() {
	if !lb.rebalanceEnabled {
		return
	}
	
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	lb.master.mu.RLock()
	defer lb.master.mu.RUnlock()
	
	// Calculate load for all servers
	serverMetrics := make([]*LoadMetrics, 0)
	for _, server := range lb.master.tabletServers {
		if server.Status == ServerStatusActive {
			metrics := lb.calculateLoadMetrics(server)
			serverMetrics = append(serverMetrics, metrics)
		}
	}
	
	if len(serverMetrics) < 2 {
		return // Need at least 2 servers for rebalancing
	}
	
	// Sort by load score
	sort.Slice(serverMetrics, func(i, j int) bool {
		return serverMetrics[i].LoadScore < serverMetrics[j].LoadScore
	})
	
	// Check if rebalancing is needed
	lightestLoad := serverMetrics[0].LoadScore
	heaviestLoad := serverMetrics[len(serverMetrics)-1].LoadScore
	
	// If the difference between lightest and heaviest is significant, rebalance
	loadDifference := heaviestLoad - lightestLoad
	if loadDifference > 0.3 { // 30% difference threshold
		lb.performRebalancing(serverMetrics)
	}
}

// performRebalancing migrates tablets from heavily loaded to lightly loaded servers
func (lb *LoadBalancer) performRebalancing(serverMetrics []*LoadMetrics) {
	// Find overloaded and underloaded servers
	var overloaded, underloaded []*LoadMetrics
	
	for _, metrics := range serverMetrics {
		if metrics.LoadScore > lb.maxLoadThreshold {
			overloaded = append(overloaded, metrics)
		} else if metrics.LoadScore < lb.minLoadThreshold {
			underloaded = append(underloaded, metrics)
		}
	}
	
	// Plan tablet migrations
	migrations := lb.planMigrations(overloaded, underloaded)
	
	// Execute migrations
	for _, migration := range migrations {
		lb.executeMigration(migration)
	}
}

// TabletMigration represents a planned tablet move
type TabletMigration struct {
	TabletID   string
	FromServer string
	ToServer   string
	Reason     string
}

// planMigrations determines which tablets to move between servers
func (lb *LoadBalancer) planMigrations(overloaded, underloaded []*LoadMetrics) []TabletMigration {
	var migrations []TabletMigration
	
	for _, overloadedServer := range overloaded {
		for _, underloadedServer := range underloaded {
			// Find suitable tablets to migrate
			candidates := lb.findMigrationCandidates(overloadedServer.ServerID, underloadedServer.ServerID)
			
			for _, tabletID := range candidates {
				migration := TabletMigration{
					TabletID:   tabletID,
					FromServer: overloadedServer.ServerID,
					ToServer:   underloadedServer.ServerID,
					Reason:     "load_balancing",
				}
				migrations = append(migrations, migration)
				
				// Limit migrations per rebalancing cycle
				if len(migrations) >= 10 {
					return migrations
				}
			}
		}
	}
	
	return migrations
}

// findMigrationCandidates identifies tablets suitable for migration
func (lb *LoadBalancer) findMigrationCandidates(fromServerID, toServerID string) []string {
	fromServer := lb.master.tabletServers[fromServerID]
	if fromServer == nil {
		return nil
	}
	
	// Prefer migrating smaller, less frequently accessed tablets
	type tabletCandidate struct {
		ID          string
		Size        int64
		AccessCount int64
		Score       float64 // Lower score = better candidate
	}
	
	var candidates []tabletCandidate
	
	for _, tabletID := range fromServer.Tablets {
		if tablet, exists := lb.master.tablets[tabletID]; exists {
			accessCount, _ := lb.getTabletAccessStats(tabletID)
			
			// Calculate migration score (lower = better candidate)
			// Prefer smaller tablets with lower access rates
			sizeScore := float64(tablet.Size) / (100 * 1024 * 1024) // Normalize to 100MB
			accessScore := float64(accessCount) / 10000            // Normalize to 10k accesses
			
			score := 0.6*sizeScore + 0.4*accessScore
			
			candidates = append(candidates, tabletCandidate{
				ID:          tabletID,
				Size:        tablet.Size,
				AccessCount: accessCount,
				Score:       score,
			})
		}
	}
	
	// Sort by score (best candidates first)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Score < candidates[j].Score
	})
	
	// Return top candidates (limit to 2 per server per cycle)
	maxCandidates := 2
	if len(candidates) < maxCandidates {
		maxCandidates = len(candidates)
	}
	
	result := make([]string, maxCandidates)
	for i := 0; i < maxCandidates; i++ {
		result[i] = candidates[i].ID
	}
	
	return result
}

// getTabletAccessStats retrieves access statistics for a tablet
func (lb *LoadBalancer) getTabletAccessStats(tabletID string) (int64, error) {
	// In a real implementation, this would query the tablet server
	// For now, return simulated data
	return 1000, nil
}

// executeMigration performs the actual tablet migration
func (lb *LoadBalancer) executeMigration(migration TabletMigration) {
	// Update tablet assignment in master's metadata
	if tablet, exists := lb.master.tablets[migration.TabletID]; exists {
		tablet.Server = migration.ToServer
		tablet.Status = TabletStatusActive // Assume migration succeeds
	}
	
	// Update server tablet lists
	if fromServer, exists := lb.master.tabletServers[migration.FromServer]; exists {
		// Remove from source server
		for i, tabletID := range fromServer.Tablets {
			if tabletID == migration.TabletID {
				fromServer.Tablets = append(fromServer.Tablets[:i], fromServer.Tablets[i+1:]...)
				break
			}
		}
	}
	
	if toServer, exists := lb.master.tabletServers[migration.ToServer]; exists {
		// Add to destination server
		toServer.Tablets = append(toServer.Tablets, migration.TabletID)
	}
	
	// TODO: Send RPC to tablet servers to perform actual migration
	// This would involve:
	// 1. Loading tablet on destination server
	// 2. Syncing data
	// 3. Updating client routing
	// 4. Unloading tablet from source server
	
	// Log the migration
	println("Executed migration: tablet", migration.TabletID, "from", migration.FromServer, "to", migration.ToServer)
}

// SetRebalancingEnabled enables or disables automatic rebalancing
func (lb *LoadBalancer) SetRebalancingEnabled(enabled bool) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.rebalanceEnabled = enabled
}

// GetLoadMetrics returns current load metrics for all servers
func (lb *LoadBalancer) GetLoadMetrics() []*LoadMetrics {
	lb.master.mu.RLock()
	defer lb.master.mu.RUnlock()
	
	var metrics []*LoadMetrics
	for _, server := range lb.master.tabletServers {
		if server.Status == ServerStatusActive {
			serverMetrics := lb.calculateLoadMetrics(server)
			metrics = append(metrics, serverMetrics)
		}
	}
	
	return metrics
}

// IsBalanced returns whether the cluster is considered well-balanced
func (lb *LoadBalancer) IsBalanced() bool {
	metrics := lb.GetLoadMetrics()
	if len(metrics) < 2 {
		return true // Single server is always "balanced"
	}
	
	// Find min and max load scores
	minLoad, maxLoad := metrics[0].LoadScore, metrics[0].LoadScore
	for _, metric := range metrics[1:] {
		if metric.LoadScore < minLoad {
			minLoad = metric.LoadScore
		}
		if metric.LoadScore > maxLoad {
			maxLoad = metric.LoadScore
		}
	}
	
	// Consider balanced if difference is less than 20%
	return (maxLoad - minLoad) < 0.2
}