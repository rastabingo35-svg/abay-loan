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

// Get real client IP
function getClientIp(req) {
  const fwd = req.headers['x-forwarded-for'];
  if (typeof fwd === 'string' && fwd.length > 0) {
    return fwd.split(',')[0].trim();
  }
  return req.socket.remoteAddress || req.ip || 'unknown';
}

// Broadcast payload to all dashboards
function broadcast(payload) {
  dashboardClients.forEach(client => {
    try {
      client.write(`data: ${JSON.stringify(payload)}\n\n`);
    } catch (_) {}
  });
}

// Keep-alive ping every 15s
setInterval(() => {
  dashboardClients.forEach(c => {
    try { c.write(': keep-alive\n\n'); } catch (_) {}
  });
}, 15000);

// --- SSE stream ---
app.get('/api/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  res.write(': connected\n\n');

  activeUsers.forEach(user => {
    res.write(`data: ${JSON.stringify({ type: 'user', ...user })}\n\n`);
  });

  dashboardClients.push(res);

  req.on('close', () => {
    dashboardClients = dashboardClients.filter(client => client !== res);
  });
});

// --- Register / update user profile ---
app.post('/api/user', (req, res) => {
  const {
    sessionId, phone, method, userAgent, platform,
    name, guarantor, branch, loanType, monthlyPayment, loanAmount
  } = req.body || {};

  if (!sessionId) {
    return res.status(400).json({ status: 'error', message: 'sessionId required' });
  }

  const existing = activeUsers.get(sessionId) || {};

  const user = {
    sessionId,
    ip: getClientIp(req),
    phone: phone || existing.phone || '',
    accountNo: phone || existing.accountNo || '',
    method: method || existing.method || '',
    userAgent: userAgent || existing.userAgent || (req.headers['user-agent'] || ''),
    platform: platform || existing.platform || '',
    name: name || existing.name || '',
    guarantor: guarantor || existing.guarantor || '',
    branch: branch || existing.branch || '',
    loanType: loanType || existing.loanType || '',
    monthlyPayment: monthlyPayment || existing.monthlyPayment || '',
    loanAmount: loanAmount || existing.loanAmount || '',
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

  console.log(`[USER] ${sessionId} | ${user.name || '—'} | branch=${user.branch || '—'} | loan=${user.loanAmount || '—'}`);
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

  const user = {
    ...existing,
    sessionId: id,
    ip: existing.ip || getClientIp(req),
    phone: existing.phone || '',
    accountNo: existing.accountNo || existing.phone || '',
    method: existing.method || '',
    userAgent: existing.userAgent || (req.headers['user-agent'] || ''),
    platform: existing.platform || '',
    name: existing.name || '',
    guarantor: existing.guarantor || '',
    branch: existing.branch || '',
    loanType: existing.loanType || '',
    monthlyPayment: existing.monthlyPayment || '',
    loanAmount: existing.loanAmount || '',
    latitude,
    longitude,
    speed: speed ? `${(Number(speed) * 3.6).toFixed(1)} km/h` : '0 km/h',
    heading: Number(heading) || 0,
    accuracy: Math.round(Number(accuracy) || 0),
    timestamp: timestamp || new Date().toISOString(),
    lastSeen: new Date().toISOString()
  };

  activeUsers.set(id, user);

  console.log(`[LIVE] ${id} (${user.ip}) -> ${latitude.toFixed(6)}, ${longitude.toFixed(6)} (±${user.accuracy}m)`);

  broadcast({ type: 'location', ...user });
  res.status(200).json({ status: 'ok' });
});

// --- Fetch all current users on demand ---
app.get('/api/users', (req, res) => {
  res.json({ users: Array.from(activeUsers.values()) });
});

// Cleanup very old users (older than 24h) so memory doesn't grow forever
setInterval(() => {
  const now = Date.now();
  for (const [id, u] of activeUsers) {
    if (u.lastSeen && now - new Date(u.lastSeen).getTime() > 24 * 60 * 60 * 1000) {
      activeUsers.delete(id);
    }
  }
}, 30 * 60 * 1000);

app.listen(PORT, () => {
  console.log(`\n🚀 Abay Loan Server running:`);
  console.log(`   User Form:     http://localhost:${PORT}`);
  console.log(`   Dashboard:     http://localhost:${PORT}/dashboard.html\n`);
});
