const express = require('express');
const path = require('path');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

let computers = new Map();
let webClients = new Set();

// Middleware
app.use(express.json());
app.use(express.static('public'));

// Log all requests for debugging
app.use((req, res, next) => {
    console.log(`📡 ${req.method} ${req.url}`);
    next();
});

// API lấy danh sách máy tính
app.get('/api/computers', (req, res) => {
    const computerList = Array.from(computers.values()).map(comp => ({
        machine_id: comp.machine_id,
        machine_name: comp.machine_name,
        connected_at: comp.connected_at,
        last_heartbeat: comp.last_heartbeat,
        ip: comp.ip,
        status: comp.status
    }));
    console.log(`✅ GET /api/computers: ${computerList.length} computers`);
    res.json(computerList);
});

// API gửi lệnh đến một máy cụ thể
app.post('/api/command/:machineId', (req, res) => {
    const { machineId } = req.params;
    const { command, params } = req.body;
    
    console.log(`📤 POST /api/command/${machineId}: ${command}`);
    
    const computer = computers.get(machineId);
    if (!computer) {
        return res.status(404).json({ error: 'Computer not found' });
    }
    if (computer.ws.readyState !== WebSocket.OPEN) {
        return res.status(404).json({ error: 'Computer offline' });
    }
    
    try {
        const message = JSON.stringify({
            type: 'command',
            command: command,
            ...params,
            timestamp: Date.now()
        });
        computer.ws.send(message);
        console.log(`✅ Command sent to ${computer.machine_name}`);
        res.json({ success: true });
    } catch (error) {
        console.error(`❌ Error: ${error.message}`);
        res.status(500).json({ error: error.message });
    }
});

// API gửi lệnh đến TẤT CẢ máy tính - QUAN TRỌNG: phải khai báo TRƯỚC route /:machineId
app.post('/api/command/all', (req, res) => {
    const { command, params } = req.body;
    let sent = 0;
    let total = computers.size;
    
    console.log(`\n📢 ========== BROADCAST ==========`);
    console.log(`📢 Command: ${command}`);
    console.log(`📢 Params:`, params);
    console.log(`📢 Total computers: ${total}`);
    
    if (total === 0) {
        console.log(`⚠️ No computers connected`);
        return res.json({ success: true, sent: 0, total: 0 });
    }
    
    computers.forEach((computer, id) => {
        if (computer.ws.readyState === WebSocket.OPEN) {
            const message = JSON.stringify({
                type: 'command',
                command: command,
                ...params,
                timestamp: Date.now()
            });
            try {
                computer.ws.send(message);
                sent++;
                console.log(`   ✅ Sent to ${computer.machine_name} (${id.substring(0, 8)}...)`);
            } catch (error) {
                console.log(`   ❌ Failed to ${computer.machine_name}: ${error.message}`);
            }
        } else {
            console.log(`   ⚠️ ${computer.machine_name} is offline`);
        }
    });
    
    console.log(`📢 Result: ${sent}/${total} computers`);
    console.log(`📢 ================================\n`);
    res.json({ success: true, sent: sent, total: total });
});

// Admin page
app.get('/admin', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

// Test route
app.get('/test', (req, res) => {
    res.json({ 
        message: 'Server is running!', 
        computers: computers.size,
        computersList: Array.from(computers.keys())
    });
});

// WebSocket connection
wss.on('connection', (ws, req) => {
    const ip = req.socket.remoteAddress;
    let machine_id = null;
    let machine_name = null;
    let isWebClient = true;
    
    console.log(`🔌 New WebSocket connection from ${ip}`);
    
    ws.on('message', (data) => {
        try {
            const message = JSON.parse(data.toString());
            
            if (message.type === 'register') {
                isWebClient = false;
                machine_id = message.machine_id;
                machine_name = message.machine_name;
                
                const computer = {
                    ws: ws,
                    machine_id: machine_id,
                    machine_name: machine_name,
                    connected_at: new Date().toISOString(),
                    last_heartbeat: new Date().toISOString(),
                    ip: ip,
                    status: 'online'
                };
                computers.set(machine_id, computer);
                console.log(`✅ Computer registered: ${machine_name} (${machine_id})`);
                
                broadcastToWebClients({
                    type: 'computer_connected',
                    computer: {
                        machine_id: machine_id,
                        machine_name: machine_name,
                        connected_at: computer.connected_at,
                        ip: ip
                    }
                });
                broadcastComputerList();
                
            } else if (message.type === 'heartbeat') {
                if (machine_id && computers.has(machine_id)) {
                    const computer = computers.get(machine_id);
                    computer.last_heartbeat = new Date().toISOString();
                    computer.status = 'online';
                    computers.set(machine_id, computer);
                    ws.send(JSON.stringify({ type: 'heartbeat_ack', timestamp: Date.now() }));
                }
            } else if (message.type === 'screen') {
                broadcastToWebClients(message);
            } else if (message.type === 'command') {
                const targetMachineId = message.machine_id;
                if (targetMachineId && computers.has(targetMachineId)) {
                    const targetComputer = computers.get(targetMachineId);
                    if (targetComputer.ws.readyState === WebSocket.OPEN) {
                        targetComputer.ws.send(JSON.stringify({
                            type: 'command',
                            command: message.command,
                            ...message,
                            timestamp: Date.now()
                        }));
                        console.log(`🔄 Forwarding command to ${targetMachineId}: ${message.command}`);
                    }
                }
            } else {
                broadcastToWebClients(message);
            }
            
        } catch (error) {
            console.error('❌ Error parsing message:', error);
        }
    });
    
    ws.on('close', () => {
        if (machine_id && computers.has(machine_id)) {
            console.log(`❌ Computer disconnected: ${machine_name}`);
            computers.delete(machine_id);
            broadcastToWebClients({
                type: 'computer_disconnected',
                machine_id: machine_id,
                machine_name: machine_name
            });
            broadcastComputerList();
        } else if (isWebClient) {
            webClients.delete(ws);
            console.log(`🌐 Web client disconnected, remaining: ${webClients.size}`);
        }
    });
    
    setTimeout(() => {
        if (isWebClient && ws.readyState === WebSocket.OPEN) {
            webClients.add(ws);
            console.log(`🌐 Web client connected, total: ${webClients.size}`);
            broadcastComputerList();
        }
    }, 100);
});

function broadcastToWebClients(message) {
    webClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(JSON.stringify(message));
        }
    });
}

function broadcastComputerList() {
    const computerList = Array.from(computers.values()).map(comp => ({
        machine_id: comp.machine_id,
        machine_name: comp.machine_name,
        connected_at: comp.connected_at,
        last_heartbeat: comp.last_heartbeat,
        ip: comp.ip,
        status: comp.status
    }));
    
    webClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(JSON.stringify({
                type: 'computer_list',
                computers: computerList
            }));
        }
    });
}

// Kiểm tra timeout mỗi 30 giây
setInterval(() => {
    const now = new Date();
    let changed = false;
    
    computers.forEach((computer, id) => {
        const lastHeartbeat = new Date(computer.last_heartbeat);
        const diffSeconds = (now - lastHeartbeat) / 1000;
        
        if (diffSeconds > 60) {
            console.log(`⚠️ Timeout: ${computer.machine_name}`);
            if (computer.ws.readyState === WebSocket.OPEN) {
                computer.ws.close();
            }
            computers.delete(id);
            changed = true;
            
            broadcastToWebClients({
                type: 'computer_disconnected',
                machine_id: id,
                machine_name: computer.machine_name,
                reason: 'timeout'
            });
        }
    });
    
    if (changed) {
        broadcastComputerList();
    }
}, 30000);

const PORT = 3000;
server.listen(PORT, () => {
    console.log(`
    ═══════════════════════════════════════
    🚀 REMOTE DESKTOP MANAGEMENT SERVER
    ═══════════════════════════════════════
    📡 Dashboard: http://localhost:${PORT}
    📊 Admin Panel: http://localhost:${PORT}/admin
    🔌 WebSocket: ws://localhost:${PORT}
    
    📝 API ENDPOINTS:
    GET  /api/computers     - List all computers
    POST /api/command/:id   - Send to specific computer
    POST /api/command/all   - Send to ALL computers ⭐
    GET  /test              - Test server status
    
    ═══════════════════════════════════════
    `);
});