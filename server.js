require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const path = require('path');
const { v4: uuidv4 } = require('uuid');

const app = express();
const server = http.createServer(app);

const PORT = process.env.PORT || 3000;
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';

// Trust Railway proxy headers
app.set('trust proxy', 1);

// ─── Socket.IO Setup ───────────────────────────────────────────────────────────
const io = new Server(server, {
    cors: {
        origin: CORS_ORIGIN,
        methods: ['GET', 'POST'],
        credentials: true,
    },
    transports: ['websocket', 'polling'],
    pingTimeout: 60000,
    pingInterval: 25000,
});

// ─── Middleware ────────────────────────────────────────────────────────────────
app.use(cors({
    origin: CORS_ORIGIN,
    credentials: true,
    methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS']
}));
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

// ─── In-Memory State ───────────────────────────────────────────────────────────
const connectedDrivers = new Map(); // socketId → { driverId, name, connectedAt }
const rideHistory = [];             // list of past sent rides

// ─── REST API ──────────────────────────────────────────────────────────────────

// Get all connected drivers
app.get('/api/drivers', (req, res) => {
    const list = Array.from(connectedDrivers.entries()).map(([socketId, info]) => ({
        socketId,
        ...info,
    }));
    res.json({ count: list.length, drivers: list });
});

// Get ride history
app.get('/api/rides', (req, res) => {
    res.json({ count: rideHistory.length, rides: rideHistory });
});

// Send ride request to a specific driver (or broadcast to all)
// POST /api/dispatch
// Body: { driverId?, pickup, destination, fare, rideId? }
app.post('/api/dispatch', (req, res) => {
    const { driverId, pickup, destination, fare } = req.body;

    if (!pickup || !destination) {
        return res.status(400).json({ error: 'pickup and destination are required' });
    }

    const ride = {
        rideId: req.body.rideId || uuidv4(),
        pickup: pickup,
        destination: destination,
        fare: fare || '',
        timestamp: new Date().toISOString(),
        sentTo: driverId || 'all',
    };

    rideHistory.push(ride);

    if (driverId) {
        // Send to specific driver
        const targetSocket = findSocketByDriverId(driverId);
        if (targetSocket) {
            io.to(targetSocket).emit('ride_request', ride);
            console.log(`📤 Ride sent to driver [${driverId}]: ${pickup} → ${destination}`);
            res.json({ success: true, message: `Sent to driver ${driverId}`, ride });
        } else {
            res.status(404).json({ error: `Driver ${driverId} not connected`, ride });
        }
    } else {
        // Broadcast to all connected drivers
        io.emit('ride_request', ride);
        console.log(`📢 Ride broadcast to all (${connectedDrivers.size} drivers): ${pickup} → ${destination}`);
        res.json({ success: true, message: `Broadcast to ${connectedDrivers.size} drivers`, ride });
    }
});

// Admin dashboard HTML page
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// ─── Helper ────────────────────────────────────────────────────────────────────
function findSocketByDriverId(driverId) {
    for (const [socketId, info] of connectedDrivers.entries()) {
        if (info.driverId === driverId) return socketId;
    }
    return null;
}

// ─── Socket.IO Events ──────────────────────────────────────────────────────────
io.on('connection', (socket) => {
    console.log(`🔌 New connection: ${socket.id}`);

    // Driver registers themselves
    socket.on('driver_connect', (data) => {
        const driverInfo = {
            driverId: data?.driverId || socket.id,
            name: data?.name || 'Unknown Driver',
            connectedAt: new Date().toISOString(),
        };
        connectedDrivers.set(socket.id, driverInfo);
        console.log(`🚗 Driver connected: [${driverInfo.driverId}] ${driverInfo.name}`);

        socket.emit('connected', {
            message: 'Connected to GTRX server',
            socketId: socket.id,
            driverId: driverInfo.driverId,
        });

        // Notify admin dashboard
        io.emit('driver_list_update', {
            count: connectedDrivers.size,
            drivers: Array.from(connectedDrivers.values()),
        });
    });

    // Driver accepts a ride
    socket.on('ride_accepted', (data) => {
        console.log(`✅ Ride accepted: rideId=${data?.rideId} by socket=${socket.id}`);
        io.emit('ride_status_update', {
            rideId: data?.rideId,
            status: 'accepted',
            driverSocketId: socket.id,
            driverInfo: connectedDrivers.get(socket.id),
        });
    });

    // Driver declines a ride
    socket.on('ride_declined', (data) => {
        console.log(`❌ Ride declined: rideId=${data?.rideId} by socket=${socket.id}`);
        io.emit('ride_status_update', {
            rideId: data?.rideId,
            status: 'declined',
            driverSocketId: socket.id,
        });
    });

    // Disconnect
    socket.on('disconnect', (reason) => {
        const driver = connectedDrivers.get(socket.id);
        if (driver) {
            console.log(`🔴 Driver disconnected: [${driver.driverId}] ${driver.name} — ${reason}`);
            connectedDrivers.delete(socket.id);
            io.emit('driver_list_update', {
                count: connectedDrivers.size,
                drivers: Array.from(connectedDrivers.values()),
            });
        } else {
            console.log(`🔴 Socket disconnected: ${socket.id} — ${reason}`);
        }
    });

    socket.on('error', (err) => {
        console.error(`⚠️  Socket error [${socket.id}]:`, err.message);
    });
});

// ─── Start Server ──────────────────────────────────────────────────────────────
server.listen(PORT, () => {
    console.log('');
    console.log('╔══════════════════════════════════════╗');
    console.log('║       GTRX Socket.IO Server          ║');
    console.log(`║  Running on http://localhost:${PORT}    ║`);
    console.log('╚══════════════════════════════════════╝');
    console.log('');
    console.log('📡 Socket.IO ready for driver connections');
    console.log('🌐 Admin dashboard: http://localhost:' + PORT);
    console.log('📮 Dispatch API:    POST http://localhost:' + PORT + '/api/dispatch');
    console.log('');
});

module.exports = { app, server, io };
