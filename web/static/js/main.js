// CryptoBigTable UI Main JavaScript

// Global utilities and helper functions
window.CryptoBigTable = {
    // Format bytes to human readable string
    formatBytes: function(bytes) {
        if (bytes === 0) return '0 B';
        const k = 1024;
        const sizes = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
        const i = Math.floor(Math.log(bytes) / Math.log(k));
        return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
    },

    // Format numbers with commas
    formatNumber: function(num) {
        return num.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    },

    // Format duration from seconds
    formatDuration: function(seconds) {
        const units = [
            { label: 'd', value: 86400 },
            { label: 'h', value: 3600 },
            { label: 'm', value: 60 },
            { label: 's', value: 1 }
        ];

        let result = [];
        let remaining = seconds;

        for (let unit of units) {
            const count = Math.floor(remaining / unit.value);
            if (count > 0) {
                result.push(count + unit.label);
                remaining -= count * unit.value;
            }
            if (result.length === 2) break; // Show max 2 units
        }

        return result.length > 0 ? result.join(' ') : '0s';
    },

    // Show notification
    showNotification: function(message, type = 'info', duration = 5000) {
        const notification = document.createElement('div');
        notification.className = `notification notification-${type}`;
        notification.innerHTML = `
            <div class="notification-content">
                <i class="fas fa-${this.getNotificationIcon(type)}"></i>
                <span>${message}</span>
                <button class="notification-close" onclick="this.parentElement.parentElement.remove()">
                    <i class="fas fa-times"></i>
                </button>
            </div>
        `;

        // Add to container (create if doesn't exist)
        let container = document.getElementById('notification-container');
        if (!container) {
            container = document.createElement('div');
            container.id = 'notification-container';
            container.className = 'notification-container';
            document.body.appendChild(container);
        }

        container.appendChild(notification);

        // Auto remove after duration
        if (duration > 0) {
            setTimeout(() => {
                if (notification.parentElement) {
                    notification.remove();
                }
            }, duration);
        }

        // Add slide-in animation
        requestAnimationFrame(() => {
            notification.classList.add('notification-show');
        });
    },

    getNotificationIcon: function(type) {
        const icons = {
            'info': 'info-circle',
            'success': 'check-circle',
            'warning': 'exclamation-triangle',
            'error': 'exclamation-circle'
        };
        return icons[type] || 'info-circle';
    },

    // API helper functions
    api: {
        // Generic API call wrapper
        call: async function(endpoint, options = {}) {
            const defaultOptions = {
                headers: {
                    'Content-Type': 'application/json'
                }
            };

            const finalOptions = { ...defaultOptions, ...options };
            
            try {
                const response = await fetch(endpoint, finalOptions);
                const data = await response.json();
                
                if (!response.ok) {
                    throw new Error(data.error_message || `HTTP ${response.status}`);
                }
                
                return data;
            } catch (error) {
                console.error('API call failed:', error);
                window.CryptoBigTable.showNotification(
                    `API Error: ${error.message}`, 
                    'error'
                );
                throw error;
            }
        },

        // Cluster operations
        getClusterStatus: function() {
            return this.call('/api/cluster/status');
        },

        triggerRebalance: function() {
            return this.call('/api/admin/rebalance', { method: 'POST' });
        },

        // Data operations
        writeData: function(data) {
            return this.call('/api/data/write', {
                method: 'POST',
                body: JSON.stringify(data)
            });
        },

        readData: function(table, rowKey, columnFamily) {
            const params = new URLSearchParams({
                table: table,
                row_key: rowKey,
                column_family: columnFamily
            });
            return this.call(`/api/data/read?${params}`);
        },

        scanData: function(table, startKey = '', endKey = '', limit = 100) {
            const params = new URLSearchParams({
                table: table,
                limit: limit.toString()
            });
            if (startKey) params.append('start_key', startKey);
            if (endKey) params.append('end_key', endKey);
            return this.call(`/api/data/scan?${params}`);
        },

        // Server operations
        getServerList: function() {
            return this.call('/api/servers/list');
        },

        getServerDetails: function(serverId) {
            return this.call(`/api/servers/details?id=${serverId}`);
        },

        // Tablet operations
        getTabletList: function() {
            return this.call('/api/tablets/list');
        },

        getTabletDetails: function(tabletId) {
            return this.call(`/api/tablets/details?id=${tabletId}`);
        },

        // Monitoring
        getMetrics: function() {
            return this.call('/api/monitoring/metrics');
        }
    },

    // Chart utilities
    charts: {
        // Default chart options
        getDefaultOptions: function(type = 'line') {
            const commonOptions = {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: {
                        position: 'bottom'
                    }
                },
                scales: {
                    y: {
                        beginAtZero: true
                    }
                }
            };

            if (type === 'doughnut' || type === 'pie') {
                delete commonOptions.scales;
            }

            return commonOptions;
        },

        // Color schemes
        colors: {
            primary: '#3b82f6',
            secondary: '#6b7280',
            success: '#10b981',
            warning: '#f59e0b',
            danger: '#ef4444',
            info: '#06b6d4',
            purple: '#8b5cf6',
            pink: '#ec4899'
        },

        // Generate color array
        getColorArray: function(count) {
            const colorValues = Object.values(this.colors);
            const result = [];
            for (let i = 0; i < count; i++) {
                result.push(colorValues[i % colorValues.length]);
            }
            return result;
        }
    },

    // Table utilities
    tables: {
        // Update table with new data
        updateTable: function(tableId, data, columns) {
            const tbody = document.querySelector(`#${tableId} tbody`);
            if (!tbody) return;

            tbody.innerHTML = '';

            if (data && data.length > 0) {
                data.forEach(row => {
                    const tr = tbody.insertRow();
                    columns.forEach(col => {
                        const td = tr.insertCell();
                        if (typeof col === 'string') {
                            td.textContent = row[col] || '';
                        } else if (typeof col === 'function') {
                            td.innerHTML = col(row);
                        } else if (col.render) {
                            td.innerHTML = col.render(row);
                        } else {
                            td.textContent = row[col.field] || '';
                        }
                    });
                });
            } else {
                const tr = tbody.insertRow();
                const td = tr.insertCell();
                td.colSpan = columns.length;
                td.className = 'empty-state';
                td.innerHTML = '<i class="fas fa-info-circle"></i> No data available';
            }
        },

        // Export table to CSV
        exportToCSV: function(tableId, filename = 'export.csv') {
            const table = document.getElementById(tableId);
            if (!table) return;

            const rows = table.querySelectorAll('tr');
            let csv = '';

            rows.forEach(row => {
                const cols = row.querySelectorAll('td, th');
                const rowData = Array.from(cols).map(col => {
                    // Remove action buttons and other non-data content
                    const text = col.textContent.trim();
                    return '"' + text.replace(/"/g, '""') + '"';
                });
                csv += rowData.join(',') + '\n';
            });

            const blob = new Blob([csv], { type: 'text/csv' });
            const url = window.URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = filename;
            a.click();
            window.URL.revokeObjectURL(url);
        }
    },

    // Form utilities
    forms: {
        // Serialize form data
        serialize: function(form) {
            const formData = new FormData(form);
            const data = {};
            for (let [key, value] of formData.entries()) {
                data[key] = value;
            }
            return data;
        },

        // Clear form
        clear: function(form) {
            const inputs = form.querySelectorAll('input, textarea, select');
            inputs.forEach(input => {
                if (input.type === 'checkbox' || input.type === 'radio') {
                    input.checked = false;
                } else {
                    input.value = '';
                }
            });
        },

        // Validate form
        validate: function(form) {
            const requiredInputs = form.querySelectorAll('[required]');
            let isValid = true;

            requiredInputs.forEach(input => {
                if (!input.value.trim()) {
                    input.classList.add('error');
                    isValid = false;
                } else {
                    input.classList.remove('error');
                }
            });

            return isValid;
        }
    },

    // Local storage utilities
    storage: {
        get: function(key) {
            try {
                const item = localStorage.getItem(key);
                return item ? JSON.parse(item) : null;
            } catch (error) {
                console.error('Storage get error:', error);
                return null;
            }
        },

        set: function(key, value) {
            try {
                localStorage.setItem(key, JSON.stringify(value));
                return true;
            } catch (error) {
                console.error('Storage set error:', error);
                return false;
            }
        },

        remove: function(key) {
            try {
                localStorage.removeItem(key);
                return true;
            } catch (error) {
                console.error('Storage remove error:', error);
                return false;
            }
        }
    },

    // WebSocket connection management
    websocket: {
        connection: null,
        reconnectAttempts: 0,
        maxReconnectAttempts: 5,
        reconnectDelay: 1000,

        connect: function() {
            if (this.connection && this.connection.readyState === WebSocket.OPEN) {
                return;
            }

            const wsUrl = `ws://${window.location.host}/ws`;
            console.log('Connecting to WebSocket:', wsUrl);

            this.connection = new WebSocket(wsUrl);

            this.connection.onopen = () => {
                console.log('WebSocket connected');
                this.reconnectAttempts = 0;
                this.updateConnectionStatus('connected');
            };

            this.connection.onclose = () => {
                console.log('WebSocket disconnected');
                this.updateConnectionStatus('disconnected');
                this.scheduleReconnect();
            };

            this.connection.onerror = (error) => {
                console.error('WebSocket error:', error);
                this.updateConnectionStatus('error');
            };

            this.connection.onmessage = (event) => {
                try {
                    const message = JSON.parse(event.data);
                    this.handleMessage(message);
                } catch (error) {
                    console.error('WebSocket message parse error:', error);
                }
            };
        },

        updateConnectionStatus: function(status) {
            const statusElement = document.getElementById('connection-status');
            if (statusElement) {
                const statusMap = {
                    'connected': '<i class="fas fa-circle text-green"></i> Connected',
                    'disconnected': '<i class="fas fa-circle text-red"></i> Disconnected',
                    'error': '<i class="fas fa-circle text-red"></i> Error',
                    'connecting': '<i class="fas fa-circle text-yellow"></i> Connecting...'
                };
                statusElement.innerHTML = statusMap[status] || status;
            }
        },

        scheduleReconnect: function() {
            if (this.reconnectAttempts < this.maxReconnectAttempts) {
                this.reconnectAttempts++;
                this.updateConnectionStatus('connecting');
                setTimeout(() => {
                    this.connect();
                }, this.reconnectDelay * this.reconnectAttempts);
            }
        },

        handleMessage: function(message) {
            console.log('WebSocket message received:', message);

            // Dispatch custom events for different message types
            const eventName = 'bigtable-' + message.type;
            const customEvent = new CustomEvent(eventName, {
                detail: message
            });
            document.dispatchEvent(customEvent);

            // Handle common message types
            switch (message.type) {
                case 'status_update':
                    this.handleStatusUpdate(message.data);
                    break;
                case 'alert':
                    this.handleAlert(message.data);
                    break;
                case 'metric_update':
                    this.handleMetricUpdate(message.data);
                    break;
            }
        },

        handleStatusUpdate: function(data) {
            // Update any status displays on the page
            console.log('Status update:', data);
        },

        handleAlert: function(data) {
            // Show alert notification
            window.CryptoBigTable.showNotification(data.message, data.type || 'info');
        },

        handleMetricUpdate: function(data) {
            // Update any metric displays on the page
            console.log('Metric update:', data);
        },

        send: function(message) {
            if (this.connection && this.connection.readyState === WebSocket.OPEN) {
                this.connection.send(JSON.stringify(message));
            } else {
                console.warn('WebSocket not connected, cannot send message');
            }
        }
    }
};

// Initialize when DOM is loaded
document.addEventListener('DOMContentLoaded', function() {
    // Set up WebSocket connection
    window.CryptoBigTable.websocket.connect();

    // Set up navigation active state
    const currentPath = window.location.pathname;
    const navLinks = document.querySelectorAll('.nav-link');
    navLinks.forEach(link => {
        if (link.getAttribute('href') === currentPath) {
            link.classList.add('active');
        }
    });

    // Set up form validation
    const forms = document.querySelectorAll('form');
    forms.forEach(form => {
        form.addEventListener('submit', function(e) {
            if (!window.CryptoBigTable.forms.validate(form)) {
                e.preventDefault();
                window.CryptoBigTable.showNotification(
                    'Please fill in all required fields', 
                    'warning'
                );
            }
        });
    });

    // Set up error handling for inputs
    const inputs = document.querySelectorAll('input[required], textarea[required], select[required]');
    inputs.forEach(input => {
        input.addEventListener('input', function() {
            if (input.value.trim()) {
                input.classList.remove('error');
            }
        });
    });

    // Set up auto-refresh for monitoring pages
    if (window.location.pathname === '/monitor') {
        // Monitoring-specific initialization is handled in monitor.html
    }

    console.log('CryptoBigTable UI initialized');
});

// Handle page visibility changes to manage WebSocket connections
document.addEventListener('visibilitychange', function() {
    if (document.hidden) {
        // Page is hidden, could pause some activities
        console.log('Page hidden');
    } else {
        // Page is visible, ensure WebSocket is connected
        console.log('Page visible');
        window.CryptoBigTable.websocket.connect();
    }
});

// Add notification styles dynamically
const notificationStyles = `
.notification-container {
    position: fixed;
    top: 1rem;
    right: 1rem;
    z-index: 1050;
    max-width: 400px;
}

.notification {
    background: white;
    border-radius: 0.5rem;
    box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1), 0 4px 6px -2px rgba(0, 0, 0, 0.05);
    margin-bottom: 0.75rem;
    opacity: 0;
    transform: translateX(100%);
    transition: all 0.3s ease;
}

.notification.notification-show {
    opacity: 1;
    transform: translateX(0);
}

.notification-content {
    display: flex;
    align-items: center;
    gap: 0.75rem;
    padding: 1rem;
}

.notification-info {
    border-left: 4px solid #06b6d4;
}

.notification-success {
    border-left: 4px solid #10b981;
}

.notification-warning {
    border-left: 4px solid #f59e0b;
}

.notification-error {
    border-left: 4px solid #ef4444;
}

.notification-close {
    background: none;
    border: none;
    color: #94a3b8;
    cursor: pointer;
    margin-left: auto;
    padding: 0.25rem;
}

.notification-close:hover {
    color: #64748b;
}

.error {
    border-color: #ef4444 !important;
    box-shadow: 0 0 0 3px rgba(239, 68, 68, 0.1) !important;
}
`;

// Add styles to document
const styleElement = document.createElement('style');
styleElement.textContent = notificationStyles;
document.head.appendChild(styleElement);