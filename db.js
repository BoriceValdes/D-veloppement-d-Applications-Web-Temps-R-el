// server/db.js
import Database from 'better-sqlite3';
import path from 'path';
import { fileURLToPath } from 'url';
import crypto from 'crypto';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const db = new Database(path.join(__dirname, 'data.sqlite'));

// Création du schéma + index
db.exec(`
  PRAGMA foreign_keys = ON;

  CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room TEXT NOT NULL,
    owner_session INTEGER NOT NULL,
    content TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (owner_session) REFERENCES sessions(id)
  );

  -- Index pour les perfs
  CREATE INDEX IF NOT EXISTS idx_items_room ON items(room);
  CREATE INDEX IF NOT EXISTS idx_sessions_token_hash ON sessions(token_hash);
`);

const hashToken = (token) =>
  crypto.createHash('sha256').update(String(token)).digest('hex');

// --- Sessions ------------------------------------------------------------

const insertSessionStmt = db.prepare(`
  INSERT INTO sessions (username, token_hash, created_at)
  VALUES (@username, @token_hash, @created_at)
  ON CONFLICT(token_hash) DO UPDATE SET username = excluded.username
  RETURNING id, username, token_hash, created_at;
`);

const getSessionByTokenHashStmt = db.prepare(`
  SELECT id, username, token_hash, created_at
  FROM sessions
  WHERE token_hash = ?
`);

export function upsertSession(username, rawToken) {
  const token_hash = hashToken(rawToken);
  const existing = getSessionByTokenHashStmt.get(token_hash);
  if (existing) return existing;

  const created_at = Date.now();
  return insertSessionStmt.get({ username, token_hash, created_at });
}

// --- Items ---------------------------------------------------------------

const listItemsStmt = db.prepare(`
  SELECT i.id, i.room, i.content, i.created_at, i.updated_at,
         s.username AS owner_username,
         s.id AS owner_session
  FROM items i
  JOIN sessions s ON s.id = i.owner_session
  WHERE i.room = ? AND i.deleted = 0
  ORDER BY i.created_at ASC
`);

const insertItemStmt = db.prepare(`
  INSERT INTO items (room, owner_session, content, created_at, updated_at, deleted)
  VALUES (@room, @owner_session, @content, @created_at, @updated_at, 0)
  RETURNING id, room, owner_session, content, created_at, updated_at, deleted;
`);

const updateItemStmt = db.prepare(`
  UPDATE items
  SET content = @content, updated_at = @updated_at
  WHERE id = @id AND deleted = 0
  RETURNING id, room, owner_session, content, created_at, updated_at, deleted;
`);

const softDeleteItemStmt = db.prepare(`
  UPDATE items
  SET deleted = 1, updated_at = @updated_at
  WHERE id = @id AND deleted = 0
  RETURNING id, room, owner_session, content, created_at, updated_at, deleted;
`);

export function listItems(room) {
  return listItemsStmt.all(room);
}

export function createItem(room, ownerSessionId, content) {
  const now = Date.now();
  return insertItemStmt.get({
    room,
    owner_session: ownerSessionId,
    content,
    created_at: now,
    updated_at: now
  });
}

export function updateItem(id, content) {
  const now = Date.now();
  return updateItemStmt.get({
    id,
    content,
    updated_at: now
  });
}

export function deleteItem(id) {
  const now = Date.now();
  return softDeleteItemStmt.get({
    id,
    updated_at: now
  });
}

export { db };
