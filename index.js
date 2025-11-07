// server/index.js
import 'dotenv/config';
import express from 'express';
import http from 'http';
import { Server } from 'socket.io';
import path from 'path';
import { fileURLToPath } from 'url';

import { setupRealtime, getStatusSnapshot } from './realtime.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = process.env.PORT || 3000;
const CLIENT_ORIGIN = process.env.CLIENT_ORIGIN || '*';

const app = express();
app.use(express.json());

// servir le client
const clientDir = path.resolve(__dirname, '..', 'client');
app.use(express.static(clientDir));

// endpoint /status (monitoring)
app.get('/status', (req, res) => {
  res.json(getStatusSnapshot());
});

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: CLIENT_ORIGIN,
    methods: ['GET', 'POST'],
  },
});

// configuration Socket.IO dans un fichier séparé
setupRealtime(io);

server.listen(PORT, () => {
  console.log(`Realtime TP server running on http://localhost:${PORT}`);
  console.log(`http://localhost:${PORT}`);
});
