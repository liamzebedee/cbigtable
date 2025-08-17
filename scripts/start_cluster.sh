#!/bin/bash

# CryptoBigTable Cluster Startup Script
# This script starts a complete Bigtable cluster with etcd, master, and tablet servers

set -e

echo "🚀 Starting CryptoBigTable Cluster"

# Configuration
ETCD_DATA_DIR="/tmp/etcd-data"
BIGTABLE_DATA_DIR="/tmp/bigtable-data"
ETCD_PORT=2379
MASTER_PORT=8080
TABLET1_PORT=8081
TABLET2_PORT=8082

# Clean up previous runs
echo "🧹 Cleaning up previous data..."
rm -rf $ETCD_DATA_DIR $BIGTABLE_DATA_DIR
mkdir -p $ETCD_DATA_DIR $BIGTABLE_DATA_DIR

# Start etcd for coordination
echo "📊 Starting etcd..."
vendor/etcd-v3.5.9-linux-amd64/etcd \
    --name etcd-node \
    --data-dir $ETCD_DATA_DIR \
    --listen-client-urls http://localhost:$ETCD_PORT \
    --advertise-client-urls http://localhost:$ETCD_PORT \
    --listen-peer-urls http://localhost:2380 \
    --initial-advertise-peer-urls http://localhost:2380 \
    --initial-cluster etcd-node=http://localhost:2380 \
    --initial-cluster-token etcd-cluster \
    --initial-cluster-state new \
    --log-level warn &
ETCD_PID=$!

# Wait for etcd to start
echo "⏳ Waiting for etcd to start..."
sleep 3

# Check if etcd is running
if ! curl -s http://localhost:$ETCD_PORT/health > /dev/null; then
    echo "❌ etcd failed to start"
    exit 1
fi
echo "✅ etcd started successfully"

# Start master server
echo "👑 Starting master server..."
go run cmd/server/main.go \
    -type=master \
    -id=master1 \
    -address=localhost:$MASTER_PORT \
    -etcd=localhost:$ETCD_PORT &
MASTER_PID=$!

# Wait for master to start
sleep 2
echo "✅ Master server started on port $MASTER_PORT"

# Start tablet servers
echo "📱 Starting tablet server 1..."
go run cmd/server/main.go \
    -type=tablet \
    -id=tablet1 \
    -address=localhost:$TABLET1_PORT \
    -master=localhost:$MASTER_PORT \
    -data=$BIGTABLE_DATA_DIR/tablet1 \
    -max-tablets=25 &
TABLET1_PID=$!

echo "📱 Starting tablet server 2..."
go run cmd/server/main.go \
    -type=tablet \
    -id=tablet2 \
    -address=localhost:$TABLET2_PORT \
    -master=localhost:$MASTER_PORT \
    -data=$BIGTABLE_DATA_DIR/tablet2 \
    -max-tablets=25 &
TABLET2_PID=$!

# Wait for tablet servers to start
sleep 2
echo "✅ Tablet servers started on ports $TABLET1_PORT and $TABLET2_PORT"

echo ""
echo "🎉 CryptoBigTable cluster is running!"
echo ""
echo "📋 Cluster Information:"
echo "  etcd:           localhost:$ETCD_PORT"
echo "  Master:         localhost:$MASTER_PORT"  
echo "  Tablet Server 1: localhost:$TABLET1_PORT"
echo "  Tablet Server 2: localhost:$TABLET2_PORT"
echo ""
echo "🔧 Usage Examples:"
echo "  # Write data"
echo "  go run cmd/client/main.go -server localhost:$MASTER_PORT -op write -key user001 -value 'John Doe'"
echo ""
echo "  # Read data"
echo "  go run cmd/client/main.go -server localhost:$MASTER_PORT -op read -key user001"
echo ""
echo "  # Scan data"
echo "  go run cmd/client/main.go -server localhost:$MASTER_PORT -op scan"
echo ""
echo "💡 Press Ctrl+C to stop the cluster"

# Create cleanup function
cleanup() {
    echo ""
    echo "🛑 Stopping cluster..."
    
    if [ ! -z "$TABLET2_PID" ]; then
        echo "  Stopping tablet server 2..."
        kill $TABLET2_PID 2>/dev/null || true
    fi
    
    if [ ! -z "$TABLET1_PID" ]; then
        echo "  Stopping tablet server 1..."
        kill $TABLET1_PID 2>/dev/null || true
    fi
    
    if [ ! -z "$MASTER_PID" ]; then
        echo "  Stopping master server..."
        kill $MASTER_PID 2>/dev/null || true
    fi
    
    if [ ! -z "$ETCD_PID" ]; then
        echo "  Stopping etcd..."
        kill $ETCD_PID 2>/dev/null || true
    fi
    
    echo "✅ Cluster stopped"
    exit 0
}

# Set up signal handling
trap cleanup SIGINT SIGTERM

# Wait for interrupt
wait