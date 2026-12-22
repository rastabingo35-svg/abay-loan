const express = require('express');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Connected dashboard clients (SSE)
let dashboardClients = [];

// In-memory store of active users: sessionId -> user object
const activeUsers = new Map();

// Helper: get real IP from request
function getClientIp(req) {
  const fwd = req.headers['x-forwarded-for'];
  if (typeof fwd === 'string' && fwd.length > 0) {
    return fwd.split(',')[0].trim();
  }
  return req.socket.remoteAddress || req.ip || 'unknown';
}

// Helper: broadcast a payload to all dashboards
function broadcast(payload) {
  dashboardClients.forEach(client => {
    try { client.write(`data: ${JSON.stringify(payload)}\n\n`); } catch (_) {}
  });
}

// Keep-alive
setInterval(() => {
  dashboardClients.forEach(c => {
    try { c.write(': keep-alive\n\n'); } catch (_) {}
  });
}, 15000);

// --- SSE stream for dashboard.html ---
app.get('/api/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  res.write(': connected\n\n');

  // Send current user snapshot so dashboard is instantly populated
  activeUsers.forEach(user => {
    res.write(`data: ${JSON.stringify({ type: 'user', ...user })}\n\n`);
  });

  dashboardClients.push(res);

  req.on('close', () => {
    dashboardClients = dashboardClients.filter(client => client !== res);
  });
});

// --- Register / update user profile (phone + payment method + device) ---
app.post('/api/user', (req, res) => {
  const { sessionId, phone, method, userAgent, platform } = req.body || {};
  if (!sessionId) {
    return res.status(400).json({ status: 'error', message: 'sessionId required' });
  }

  const existing = activeUsers.get(sessionId) || {};
  const ip = getClientIp(req);

  const user = {
    sessionId,
    ip,
    phone: phone || existing.phone || '',
    method: method || existing.method || '',
    userAgent: userAgent || existing.userAgent || (req.headers['user-agent'] || ''),
    platform: platform || existing.platform || '',
    latitude: existing.latitude,
    longitude: existing.longitude,
    accuracy: existing.accuracy,
    speed: existing.speed,
    heading: existing.heading,
    timestamp: existing.timestamp,
    lastSeen: new Date().toISOString()
  };

  activeUsers.set(sessionId, user);
  broadcast({ type: 'user', ...user });

  console.log(`[USER] ${sessionId} ip=${ip} phone=${user.phone} method=${user.method}`);

  res.status(200).json({ status: 'ok', user });
});

// --- Receive live location updates ---
app.post('/api/location', (req, res) => {
  const { sessionId, latitude, longitude, speed, heading, accuracy, timestamp } = req.body || {};

  if (typeof latitude !== 'number' || typeof longitude !== 'number') {
    return res.status(400).json({ status: 'error', message: 'latitude and longitude required' });
  }

  const id = sessionId || 'anonymous';
  const existing = activeUsers.get(id) || {};
  const ip = getClientIp(req);

  const user = {
    sessionId: id,
    ip: existing.ip || ip,
    phone: existing.phone || '',
    method: existing.method || '',
    userAgent: existing.userAgent || (req.headers['user-agent'] || ''),
    platform: existing.platform || '',
    latitude,
    longitude,
    speed: speed ? `${(Number(speed) * 3.6).toFixed(1)} km/h` : '0 km/h',
    heading: Number(heading) || 0,
    accuracy: Math.round(Number(accuracy) || 0),
    timestamp: timestamp || new Date().toISOString(),
    lastSeen: new Date().toISOString()
  };

  activeUsers.set(id, user);

  console.log(`[LIVE] ${id} (${user.ip}) -> ${user.latitude.toFixed(6)}, ${user.longitude.toFixed(6)} (±${user.accuracy}m)`);

  broadcast({ type: 'location', ...user });

  res.status(200).json({ status: 'ok' });
});

// Endpoint for dashboard to fetch current users on demand
app.get('/api/users', (req, res) => {
  res.json({ users: Array.from(activeUsers.values()) });
});

app.listen(PORT, () => {
  console.log(`\n🚀 Server running:`);
  console.log(`   Bonus Claim:     http://localhost:${PORT}`);
  console.log(`   Live Dashboard:  http://localhost:${PORT}/dashboard.html\n`);
});
