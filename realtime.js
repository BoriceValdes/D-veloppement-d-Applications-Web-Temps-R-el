// server/realtime.js
import {
  db,
  upsertSession,
  listItems,
  createItem,
  updateItem,
  deleteItem,
} from './db.js';

const SHARED_TOKEN = process.env.SHARED_TOKEN || 'exam-local-token';
const INACTIVITY_MS = Number(process.env.INACTIVITY_MS || 5 * 60 * 1000); // 5 minutes par défaut;

// Monitoring global
let activeConnections = 0;
let totalEvents = 0;
let totalMessages = 0;
const connectionsByRoom = new Map(); // room -> count

// Présence
const usersByRoom = new Map(); // room -> Map<socketId, username>

// CRDT simple : G-Counter par room (score global)
const countersByRoom = new Map(); // room -> { [sessionId]: number }

function incrementRoom(room) {
  const curr = connectionsByRoom.get(room) || 0;
  connectionsByRoom.set(room, curr + 1);
}

function decrementRoom(room) {
  const curr = connectionsByRoom.get(room) || 0;
  const next = Math.max(0, curr - 1);
  if (next === 0) connectionsByRoom.delete(room);
  else connectionsByRoom.set(room, next);
}

function getRoomUsers(room) {
  const map = usersByRoom.get(room);
  if (!map) return [];
  return [...new Set(map.values())];
}

function broadcastPresence(room, io) {
  io.to(room).emit('presence:list', {
    room,
    users: getRoomUsers(room),
  });
}

// Rate limiter simple
function makeRateLimiter({ maxPerSecond = 20 } = {}) {
  let count = 0;
  let last = Date.now();

  return () => {
    const now = Date.now();
    if (now - last > 1000) {
      count = 0;
      last = now;
    }
    count++;
    return count <= maxPerSecond;
  };
}

// Inactivité : déconnexion après X ms de silence
function makeInactivityManager(socket, { username, room }) {
  let timerId = null;

  const delay = INACTIVITY_MS;

  function touch() {
    if (timerId) clearTimeout(timerId);
    timerId = setTimeout(() => {
      console.warn(
        `[INACTIVITY] Disconnecting ${username} from room ${room} after ${delay}ms of inactivity`
      );
      socket.disconnect(true);
    }, delay);
  }

  function clear() {
    if (timerId) clearTimeout(timerId);
  }

  // on lance directement
  touch();

  return { touch, clear };
}

// CRDT G-counter utils
function getRoomCounter(room) {
  let counter = countersByRoom.get(room);
  if (!counter) {
    counter = {};
    countersByRoom.set(room, counter);
  }
  return counter;
}

function getRoomCounterTotal(room) {
  const counter = countersByRoom.get(room);
  if (!counter) return 0;
  return Object.values(counter).reduce((sum, v) => sum + v, 0);
}

export function getStatusSnapshot() {
  return {
    timestamp: new Date().toISOString(),
    activeConnections,
    totalEvents,
    totalMessages,
    rooms: Array.from(connectionsByRoom.entries()).map(([room, count]) => ({
      room,
      connections: count,
    })),
  };
}

export function setupRealtime(io) {
  // Middleware d'auth
  io.use((socket, next) => {
    const { room, sharedToken } = socket.handshake.query;
    const { username, sessionToken } = socket.handshake.auth || {};

    if (!sharedToken || sharedToken !== SHARED_TOKEN) {
      return next(new Error('INVALID_SHARED_TOKEN'));
    }

    if (!room || typeof room !== 'string' || room.trim().length < 1) {
      return next(new Error('INVALID_ROOM'));
    }

    if (!username || typeof username !== 'string' || username.trim().length < 3) {
      return next(new Error('INVALID_USERNAME'));
    }

    if (!sessionToken || typeof sessionToken !== 'string' || sessionToken.length < 8) {
      return next(new Error('INVALID_SESSION_TOKEN'));
    }

    const session = upsertSession(username.trim(), sessionToken);
    socket.data.session = session;
    socket.data.username = session.username;
    socket.data.room = room.trim();
    socket.data.rateCheck = makeRateLimiter({ maxPerSecond: 15 });

    next();
  });

  io.on('connection', (socket) => {
    totalEvents++;
    activeConnections++;

    const { room } = socket.data;
    const username = socket.data.username;
    const sessionId = socket.data.session.id;

    incrementRoom(room);
    socket.join(room);

    // Tracking présence
    let roomMap = usersByRoom.get(room);
    if (!roomMap) {
      roomMap = new Map();
      usersByRoom.set(room, roomMap);
    }
    roomMap.set(socket.id, username);

    console.log(`[join] ${username} in room ${room}`);
    io.to(room).emit('presence:update', {
      type: 'join',
      username,
      active: activeConnections,
    });
    broadcastPresence(room, io);

    // Inactivité
    const inactivity = makeInactivityManager(socket, { username, room });

    // État initial
    const initialItems = listItems(room);
    socket.emit('items:state', initialItems);

    io.to(room).emit('monitor:connections', {
      room,
      connections: connectionsByRoom.get(room) || 0,
    });

    // État du counter CRDT
    socket.emit('counter:state', {
      room,
      total: getRoomCounterTotal(room),
    });

    // Helper : activité détectée
    function touchActivity() {
      inactivity.touch();
    }

    // --- Latence ---------------------------------------------------------
    socket.on('latency:ping', (payload = {}) => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      socket.emit('latency:pong', {
        clientSentAt: payload.clientSentAt || Date.now(),
        serverReceivedAt: Date.now(),
      });
    });

    // --- Items -----------------------------------------------------------
    socket.on('items:list', () => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      const items = listItems(room);
      socket.emit('items:state', items);
    });

    socket.on('items:add', (payload = {}) => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      let { content } = payload;
      if (typeof content !== 'string') {
        socket.emit('items:error', {
          code: 'INVALID_PAYLOAD',
          message: 'Le contenu doit être une chaîne de caractères.',
        });
        return;
      }

      content = content.trim();
      if (!content || content.length > 200) {
        socket.emit('items:error', {
          code: 'INVALID_CONTENT',
          message: 'Contenu invalide ou trop long (max 200 caractères).',
        });
        return;
      }

      const item = createItem(room, sessionId, content);
      totalMessages++;

      const itemDto = {
        id: item.id,
        room: item.room,
        content: item.content,
        created_at: item.created_at,
        updated_at: item.updated_at,
        owner_session: item.owner_session,
        owner_username: username,
      };

      io.to(room).emit('items:added', {
        item: itemDto,
        by: username,
      });

      io.to(room).emit('monitor:log', {
        at: Date.now(),
        type: 'add',
        by: username,
        itemId: item.id,
      });
    });

    socket.on('items:update', (payload = {}) => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      const { id } = payload;
      let { content } = payload;

      if (typeof id !== 'number') {
        socket.emit('items:error', {
          code: 'INVALID_ID',
          message: "L'identifiant de l'item est invalide.",
        });
        return;
      }

      if (typeof content !== 'string') {
        socket.emit('items:error', {
          code: 'INVALID_PAYLOAD',
          message: 'Le contenu doit être une chaîne de caractères.',
        });
        return;
      }

      content = content.trim();
      if (!content || content.length > 200) {
        socket.emit('items:error', {
          code: 'INVALID_CONTENT',
          message: 'Contenu invalide ou trop long (max 200 caractères).',
        });
        return;
      }

      // Vérification propriétaire
      const row = db
        .prepare(`SELECT owner_session FROM items WHERE id = ? AND deleted = 0`)
        .get(id);

      if (!row) {
        socket.emit('items:error', {
          code: 'NOT_FOUND',
          message: "L'item n'existe pas ou a été supprimé.",
        });
        return;
      }

      if (row.owner_session !== sessionId) {
        console.warn(
          `[SECURITY] ${username} tried to edit item ${id} not owned by them`
        );
        socket.emit('items:error', {
          code: 'NOT_OWNER',
          message: 'Vous ne pouvez modifier que vos propres items.',
        });
        return;
      }

      const updated = updateItem(id, content);
      if (!updated) {
        socket.emit('items:error', {
          code: 'UPDATE_FAILED',
          message: "La mise à jour de l'item a échoué.",
        });
        return;
      }

      const itemDto = {
        id: updated.id,
        room: updated.room,
        content: updated.content,
        created_at: updated.created_at,
        updated_at: updated.updated_at,
        owner_session: updated.owner_session,
        owner_username: username,
      };

      io.to(room).emit('items:updated', {
        item: itemDto,
        by: username,
      });

      io.to(room).emit('monitor:log', {
        at: Date.now(),
        type: 'update',
        by: username,
        itemId: updated.id,
      });
    });

    socket.on('items:delete', (payload = {}) => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      const { id } = payload;
      if (typeof id !== 'number') {
        socket.emit('items:error', {
          code: 'INVALID_ID',
          message: "L'identifiant de l'item est invalide.",
        });
        return;
      }

      const row = db
        .prepare(`SELECT owner_session FROM items WHERE id = ? AND deleted = 0`)
        .get(id);

      if (!row) {
        socket.emit('items:error', {
          code: 'NOT_FOUND',
          message: "L'item n'existe pas ou a été supprimé.",
        });
        return;
      }

      if (row.owner_session !== sessionId) {
        console.warn(
          `[SECURITY] ${username} tried to delete item ${id} not owned by them`
        );
        socket.emit('items:error', {
          code: 'NOT_OWNER',
          message: 'Vous ne pouvez supprimer que vos propres items.',
        });
        return;
      }

      const deleted = deleteItem(id);
      if (!deleted) {
        socket.emit('items:error', {
          code: 'DELETE_FAILED',
          message: "La suppression de l'item a échoué.",
        });
        return;
      }

      io.to(room).emit('items:deleted', {
        id,
        by: username,
      });

      io.to(room).emit('monitor:log', {
        at: Date.now(),
        type: 'delete',
        by: username,
        itemId: id,
      });
    });

    // --- CRDT G-Counter (score global) -----------------------------------
    socket.on('counter:increment', () => {
      if (!socket.data.rateCheck()) return;
      touchActivity();
      totalEvents++;

      const counter = getRoomCounter(room);
      const key = String(sessionId);
      counter[key] = (counter[key] || 0) + 1;

      const total = getRoomCounterTotal(room);

      io.to(room).emit('counter:state', {
        room,
        total,
      });

      io.to(room).emit('monitor:log', {
        at: Date.now(),
        type: 'counter_increment',
        by: username,
        counterTotal: total,
      });
    });

    // --- Déconnexion -----------------------------------------------------
    socket.on('disconnect', (reason) => {
      activeConnections--;
      decrementRoom(room);
      inactivity.clear();

      const roomMap = usersByRoom.get(room);
      if (roomMap) {
        roomMap.delete(socket.id);
        if (roomMap.size === 0) {
          usersByRoom.delete(room);
        }
      }

      io.to(room).emit('presence:update', {
        type: 'leave',
        username,
        active: activeConnections,
        reason,
      });

      broadcastPresence(room, io);

      io.to(room).emit('monitor:connections', {
        room,
        connections: connectionsByRoom.get(room) || 0,
      });

      console.log(`[leave] ${username} from room ${room} (${reason})`);
    });
  });
}
