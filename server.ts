import express from 'express';
import http from 'node:http';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer, WebSocket } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const VAULTS_ROOT = path.resolve(__dirname, '.vimal-vaults');
const VALID_VAULT_RE = /^[a-zA-Z0-9_-]{24,64}$/;
const VALID_ID_RE = /^[a-zA-Z0-9_-]{1,128}$/;

interface VaultMeta {
  theme: 'light' | 'dark';
  timeout: number;
  limitGB: number;
  updatedAt: number;
  passHash?: string | null;
  passSalt?: string | null;
  skipAuth?: boolean;
  passUpdatedAt?: number;
}

interface Tombstones {
  folders: Record<string, number>;
  categories: Record<string, number>;
  documents: Record<string, number>;
  shares: Record<string, number>;
}

interface VaultState {
  revision: number;
  meta: VaultMeta | null;
  folders: Record<string, Record<string, unknown>>;
  categories: Record<string, Record<string, unknown>>;
  documents: Record<string, Record<string, unknown>>;
  shares: Record<string, Record<string, unknown>>;
  tombstones: Tombstones;
}

interface RoomClient {
  ws: WebSocket;
  clientId: string;
}

const vaultCache = new Map<string, VaultState>();
const vaultWriteChains = new Map<string, Promise<unknown>>();
const wsRooms = new Map<string, Set<RoomClient>>();
const sseRooms = new Map<string, Set<{ res: express.Response; clientId: string }>>();

function createEmptyVaultState(): VaultState {
  return {
    revision: 0,
    meta: null,
    folders: {},
    categories: {},
    documents: {},
    shares: {},
    tombstones: { folders: {}, categories: {}, documents: {}, shares: {} }
  };
}

function isValidVaultId(id: string): boolean {
  return typeof id === 'string' && VALID_VAULT_RE.test(id);
}

function isValidEntityId(id: string): boolean {
  return typeof id === 'string' && VALID_ID_RE.test(id);
}

function vaultDir(vid: string): string {
  return path.join(VAULTS_ROOT, vid);
}

function withVaultLock<T>(vid: string, fn: () => Promise<T>): Promise<T> {
  const prev = vaultWriteChains.get(vid) || Promise.resolve();
  const next = prev.then(fn, fn);
  vaultWriteChains.set(
    vid,
    next.then(
      () => undefined,
      () => undefined
    )
  );
  return next;
}

async function loadVaultState(vid: string): Promise<VaultState> {
  const cached = vaultCache.get(vid);
  if (cached) return cached;
  const dir = vaultDir(vid);
  const statePath = path.join(dir, 'state.json');
  try {
    const raw = await fsp.readFile(statePath, 'utf8');
    const parsed = JSON.parse(raw) as Partial<VaultState>;
    const normalized: VaultState = {
      revision: Number(parsed.revision) || 0,
      meta: parsed.meta || null,
      folders: parsed.folders || {},
      categories: parsed.categories || {},
      documents: parsed.documents || {},
      shares: parsed.shares || {},
      tombstones: {
        folders: parsed.tombstones?.folders || {},
        categories: parsed.tombstones?.categories || {},
        documents: parsed.tombstones?.documents || {},
        shares: parsed.tombstones?.shares || {}
      }
    };
    vaultCache.set(vid, normalized);
    return normalized;
  } catch {
    const fresh = createEmptyVaultState();
    vaultCache.set(vid, fresh);
    return fresh;
  }
}

async function persistVaultState(vid: string, state: VaultState): Promise<void> {
  const dir = vaultDir(vid);
  await fsp.mkdir(dir, { recursive: true });
  const tmpPath = path.join(dir, `state.${Date.now()}.tmp`);
  await fsp.writeFile(tmpPath, JSON.stringify(state), 'utf8');
  await fsp.rename(tmpPath, path.join(dir, 'state.json'));
}

function getConnectedDeviceCount(vid: string): number {
  const wsCount = wsRooms.get(vid)?.size || 0;
  const sseCount = sseRooms.get(vid)?.size || 0;
  return Math.max(1, wsCount || sseCount);
}

function broadcastVaultEvent(
  vid: string,
  payload: { type: string; kind?: string; entityId?: string; revision: number; sourceClientId?: string }
): void {
  const connectedDevices = getConnectedDeviceCount(vid);
  const msg = JSON.stringify({ ...payload, connectedDevices, serverTs: Date.now() });

  const clients = wsRooms.get(vid);
  if (clients) {
    for (const client of clients) {
      if (client.ws.readyState === WebSocket.OPEN) {
        try {
          client.ws.send(msg);
        } catch {
          // ignore stale socket
        }
      }
    }
  }

  const sseClients = sseRooms.get(vid);
  if (sseClients) {
    for (const c of sseClients) {
      if (payload.sourceClientId && c.clientId === payload.sourceClientId && payload.type === 'vault-update') {
        continue;
      }
      try {
        c.res.write(`event: ${payload.type}\ndata: ${msg}\n\n`);
      } catch {
        // ignore closed SSE response
      }
    }
  }
}

function mergeBucket(
  target: Record<string, Record<string, unknown>>,
  targetTombs: Record<string, number>,
  incomingItems: unknown[],
  incomingTombs: Record<string, number>
): boolean {
  let changed = false;

  for (const [id, rawTs] of Object.entries(incomingTombs || {})) {
    if (!isValidEntityId(id)) continue;
    const ts = Number(rawTs) || 0;
    if (ts > (targetTombs[id] || 0)) {
      targetTombs[id] = ts;
      const existing = target[id];
      const existingUt = existing ? Number(existing.updatedAt || existing.createdAt || 0) : 0;
      if (existing && ts >= existingUt) {
        delete target[id];
      }
      changed = true;
    }
  }

  for (const item of incomingItems || []) {
    if (!item || typeof item !== 'object') continue;
    const rec = item as Record<string, unknown>;
    const id = String(rec.id || '');
    if (!isValidEntityId(id)) continue;
    const inUt = Number(rec.updatedAt || rec.createdAt || 0);
    const tomb = targetTombs[id] || 0;
    if (tomb >= inUt) continue;

    const existing = target[id];
    const exUt = existing ? Number(existing.updatedAt || existing.createdAt || 0) : 0;
    if (!existing || inUt > exUt) {
      target[id] = { ...rec, id };
      changed = true;
    }
  }

  return changed;
}

async function startServer() {
  await fsp.mkdir(VAULTS_ROOT, { recursive: true });

  const app = express();
  app.use(express.json({ limit: '16mb' }));

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, ts: Date.now() });
  });

  app.get('/api/vaults/:vid/state', async (req, res) => {
    const vid = req.params.vid;
    if (!isValidVaultId(vid)) return res.status(400).json({ error: 'Invalid vault ID' });
    const state = await loadVaultState(vid);
    res.json({
      ...state,
      serverTs: Date.now(),
      connectedDevices: getConnectedDeviceCount(vid)
    });
  });

  app.get('/api/vaults/:vid/events', (req, res) => {
    const vid = req.params.vid;
    if (!isValidVaultId(vid)) return res.status(400).end();
    const clientId = String(req.query.clientId || '');

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders?.();

    let set = sseRooms.get(vid);
    if (!set) {
      set = new Set();
      sseRooms.set(vid, set);
    }
    const entry = { res, clientId };
    set.add(entry);

    const hb = setInterval(() => {
      try {
        res.write(`: ping\n\n`);
      } catch {
        clearInterval(hb);
      }
    }, 20000);

    req.on('close', () => {
      clearInterval(hb);
      set?.delete(entry);
      if (set && set.size === 0) sseRooms.delete(vid);
    });
  });

  app.post('/api/vaults/:vid/sync', async (req, res) => {
    const vid = req.params.vid;
    if (!isValidVaultId(vid)) return res.status(400).json({ error: 'Invalid vault ID' });
    const body = req.body || {};
    const clientId = String(body.clientId || '');

    const result = await withVaultLock(vid, async () => {
      const state = await loadVaultState(vid);
      let changed = false;

      const tombs = body.tombstones || {};
      if (mergeBucket(state.folders, state.tombstones.folders, body.folders || [], tombs.folders || {})) {
        changed = true;
      }
      if (mergeBucket(state.categories, state.tombstones.categories, body.categories || [], tombs.categories || {})) {
        changed = true;
      }
      if (mergeBucket(state.documents, state.tombstones.documents, body.documents || [], tombs.documents || {})) {
        changed = true;
      }
      if (mergeBucket(state.shares, state.tombstones.shares, body.shares || [], tombs.shares || {})) {
        changed = true;
      }

      const inMeta = body.meta as Partial<VaultMeta> | undefined;
      if (inMeta && typeof inMeta === 'object') {
        const curMeta: VaultMeta = state.meta || {
          theme: 'light',
          timeout: 15,
          limitGB: 10,
          updatedAt: 0,
          passHash: null,
          passSalt: null,
          skipAuth: false,
          passUpdatedAt: 0
        };
        const inUt = Number(inMeta.updatedAt) || 0;
        if (inUt > (curMeta.updatedAt || 0)) {
          curMeta.theme = inMeta.theme === 'dark' ? 'dark' : 'light';
          curMeta.timeout = typeof inMeta.timeout === 'number' ? inMeta.timeout : curMeta.timeout;
          curMeta.limitGB = typeof inMeta.limitGB === 'number' && inMeta.limitGB > 0 ? inMeta.limitGB : curMeta.limitGB;
          curMeta.updatedAt = inUt;
          changed = true;
        }
        const inPassTs = Number(inMeta.passUpdatedAt) || 0;
        if (inPassTs > (curMeta.passUpdatedAt || 0)) {
          curMeta.passHash = inMeta.passHash || null;
          curMeta.passSalt = inMeta.passSalt || null;
          curMeta.skipAuth = curMeta.passHash ? false : !!inMeta.skipAuth;
          curMeta.passUpdatedAt = inPassTs;
          changed = true;
        }
        state.meta = curMeta;
      }

      if (changed) {
        state.revision += 1;
        await persistVaultState(vid, state);
      }

      return { state, changed };
    });

    if (result.changed) {
      broadcastVaultEvent(vid, {
        type: 'vault-update',
        kind: 'sync',
        revision: result.state.revision,
        sourceClientId: clientId
      });
    }

    res.json({
      ...result.state,
      serverTs: Date.now(),
      connectedDevices: getConnectedDeviceCount(vid)
    });
  });

  app.put('/api/vaults/:vid/meta', async (req, res) => {
    const vid = req.params.vid;
    if (!isValidVaultId(vid)) return res.status(400).json({ error: 'Invalid vault ID' });
    const body = req.body || {};
    const clientId = String(body.clientId || '');

    const state = await withVaultLock(vid, async () => {
      const s = await loadVaultState(vid);
      const cur: VaultMeta = s.meta || {
        theme: 'light',
        timeout: 15,
        limitGB: 10,
        updatedAt: 0,
        passHash: null,
        passSalt: null,
        skipAuth: false,
        passUpdatedAt: 0
      };
      const nextUt = Math.max(Date.now(), Number(body.updatedAt) || 0, (cur.updatedAt || 0) + 1);
      cur.theme = body.theme === 'dark' ? 'dark' : 'light';
      cur.timeout = typeof body.timeout === 'number' ? body.timeout : cur.timeout;
      cur.limitGB = typeof body.limitGB === 'number' && body.limitGB > 0 ? body.limitGB : cur.limitGB;
      cur.updatedAt = nextUt;
      const inPassTs = Number(body.passUpdatedAt) || 0;
      if (inPassTs >= (cur.passUpdatedAt || 0)) {
        cur.passHash = body.passHash || null;
        cur.passSalt = body.passSalt || null;
        cur.skipAuth = cur.passHash ? false : !!body.skipAuth;
        cur.passUpdatedAt = inPassTs || nextUt;
      }
      s.meta = cur;
      s.revision += 1;
      await persistVaultState(vid, s);
      return s;
    });

    broadcastVaultEvent(vid, {
      type: 'vault-update',
      kind: 'meta',
      revision: state.revision,
      sourceClientId: clientId
    });
    res.json({ ok: true, revision: state.revision, meta: state.meta });
  });

  const registerEntityRoutes = (bucket: 'folders' | 'categories' | 'documents' | 'shares', kind: string) => {
    app.put(`/api/vaults/:vid/${bucket}/:id`, async (req, res) => {
      const { vid, id } = req.params;
      if (!isValidVaultId(vid) || !isValidEntityId(id)) {
        return res.status(400).json({ error: 'Invalid ID' });
      }
      const body = { ...(req.body || {}) };
      const clientId = String(body.clientId || '');
      delete body.clientId;

      const state = await withVaultLock(vid, async () => {
        const s = await loadVaultState(vid);
        const existing = s[bucket][id];
        const nextUt = Math.max(Date.now(), Number(body.updatedAt) || 0);
        const prevUt = existing ? Number(existing.updatedAt || existing.createdAt || 0) : 0;
        if (!existing || nextUt >= prevUt) {
          s[bucket][id] = { ...body, id, updatedAt: Math.max(nextUt, prevUt) };
          if (s.tombstones[bucket][id] && s.tombstones[bucket][id] <= nextUt) {
            delete s.tombstones[bucket][id];
          }
          s.revision += 1;
          await persistVaultState(vid, s);
        }
        return s;
      });

      broadcastVaultEvent(vid, {
        type: 'vault-update',
        kind,
        entityId: id,
        revision: state.revision,
        sourceClientId: clientId
      });
      res.json({ ok: true, revision: state.revision });
    });

    app.delete(`/api/vaults/:vid/${bucket}/:id`, async (req, res) => {
      const { vid, id } = req.params;
      if (!isValidVaultId(vid) || !isValidEntityId(id)) {
        return res.status(400).json({ error: 'Invalid ID' });
      }
      const clientId = String(req.query.clientId || '');

      const state = await withVaultLock(vid, async () => {
        const s = await loadVaultState(vid);
        const existing = s[bucket][id];
        const prevUt = existing ? Number(existing.updatedAt || existing.createdAt || 0) : 0;
        const tombTs = Math.max(Date.now(), prevUt + 1, (s.tombstones[bucket][id] || 0) + 1);
        delete s[bucket][id];
        s.tombstones[bucket][id] = tombTs;
        s.revision += 1;
        await persistVaultState(vid, s);

        if (bucket === 'documents') {
          await fsp.rm(path.join(vaultDir(vid), 'files', id), { force: true }).catch(() => {});
          await fsp.rm(path.join(vaultDir(vid), 'thumbs', id), { force: true }).catch(() => {});
        }
        return s;
      });

      broadcastVaultEvent(vid, {
        type: 'vault-update',
        kind,
        entityId: id,
        revision: state.revision,
        sourceClientId: clientId
      });
      res.json({ ok: true, revision: state.revision });
    });
  };

  registerEntityRoutes('folders', 'folder');
  registerEntityRoutes('categories', 'category');
  registerEntityRoutes('documents', 'document');
  registerEntityRoutes('shares', 'share');

  app.head('/api/vaults/:vid/files/:id', async (req, res) => {
    const { vid, id } = req.params;
    if (!isValidVaultId(vid) || !isValidEntityId(id)) return res.status(400).end();
    const fp = path.join(vaultDir(vid), 'files', id);
    if (!fs.existsSync(fp)) return res.status(404).end();
    res.status(200).end();
  });

  app.get('/api/vaults/:vid/files/:id', async (req, res) => {
    const { vid, id } = req.params;
    if (!isValidVaultId(vid) || !isValidEntityId(id)) return res.status(400).end();
    const fp = path.join(vaultDir(vid), 'files', id);
    if (!fs.existsSync(fp)) return res.status(404).end();
    res.sendFile(fp);
  });

  app.post(
    '/api/vaults/:vid/files/:id',
    express.raw({ type: '*/*', limit: '205mb' }),
    async (req, res) => {
      const { vid, id } = req.params;
      if (!isValidVaultId(vid) || !isValidEntityId(id)) return res.status(400).end();
      const clientId = String(req.query.clientId || '');
      const bump = req.query.bump === '1';
      const filesDir = path.join(vaultDir(vid), 'files');
      await fsp.mkdir(filesDir, { recursive: true });
      const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from(req.body || '');
      await fsp.writeFile(path.join(filesDir, id), buf);

      let revision = 0;
      if (bump) {
        const state = await withVaultLock(vid, async () => {
          const s = await loadVaultState(vid);
          const doc = s.documents[id];
          if (doc) {
            const now = Date.now();
            doc.fileVersion = (Number(doc.fileVersion) || 1) + 1;
            doc.fileUpdatedAt = now;
            doc.updatedAt = Math.max(now, Number(doc.updatedAt) || 0);
            doc.hasFile = true;
          }
          s.revision += 1;
          await persistVaultState(vid, s);
          return s;
        });
        revision = state.revision;
        broadcastVaultEvent(vid, {
          type: 'vault-update',
          kind: 'file',
          entityId: id,
          revision,
          sourceClientId: clientId
        });
      }
      res.json({ ok: true, size: buf.length, revision });
    }
  );

  app.get('/api/vaults/:vid/thumbs/:id', async (req, res) => {
    const { vid, id } = req.params;
    if (!isValidVaultId(vid) || !isValidEntityId(id)) return res.status(400).end();
    const fp = path.join(vaultDir(vid), 'thumbs', id);
    if (!fs.existsSync(fp)) return res.status(404).end();
    res.setHeader('Content-Type', 'image/jpeg');
    res.sendFile(fp);
  });

  app.post(
    '/api/vaults/:vid/thumbs/:id',
    express.raw({ type: '*/*', limit: '4mb' }),
    async (req, res) => {
      const { vid, id } = req.params;
      if (!isValidVaultId(vid) || !isValidEntityId(id)) return res.status(400).end();
      const thumbsDir = path.join(vaultDir(vid), 'thumbs');
      await fsp.mkdir(thumbsDir, { recursive: true });
      const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from(req.body || '');
      await fsp.writeFile(path.join(thumbsDir, id), buf);
      res.json({ ok: true });
    }
  );

  app.delete('/api/vaults/:vid', async (req, res) => {
    const vid = req.params.vid;
    if (!isValidVaultId(vid)) return res.status(400).json({ error: 'Invalid vault ID' });
    const clientId = String(req.query.clientId || '');

    await withVaultLock(vid, async () => {
      vaultCache.delete(vid);
      await fsp.rm(vaultDir(vid), { recursive: true, force: true }).catch(() => {});
    });

    broadcastVaultEvent(vid, {
      type: 'vault-update',
      kind: 'wipe',
      revision: 0,
      sourceClientId: clientId
    });
    res.json({ ok: true });
  });

  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true });

  server.on('upgrade', (req, socket, head) => {
    try {
      const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
      if (url.pathname !== '/ws') {
        socket.destroy();
        return;
      }
      const vid = url.searchParams.get('vault') || '';
      const clientId = url.searchParams.get('clientId') || '';
      if (!isValidVaultId(vid)) {
        socket.destroy();
        return;
      }
      wss.handleUpgrade(req, socket, head, ws => {
        wss.emit('connection', ws, vid, clientId);
      });
    } catch {
      socket.destroy();
    }
  });

  wss.on('connection', async (ws: WebSocket, vid: string, clientId: string) => {
    let room = wsRooms.get(vid);
    if (!room) {
      room = new Set();
      wsRooms.set(vid, room);
    }
    const client: RoomClient = { ws, clientId };
    room.add(client);

    const state = await loadVaultState(vid);
    try {
      ws.send(
        JSON.stringify({
          type: 'init',
          revision: state.revision,
          connectedDevices: getConnectedDeviceCount(vid),
          serverTs: Date.now()
        })
      );
    } catch {
      // ignore
    }

    broadcastVaultEvent(vid, {
      type: 'presence',
      revision: state.revision,
      sourceClientId: clientId
    });

    ws.on('message', raw => {
      try {
        const msg = JSON.parse(String(raw || ''));
        if (msg && msg.type === 'ping' && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'pong', ts: Date.now() }));
        }
      } catch {
        // ignore
      }
    });

    ws.on('close', () => {
      room?.delete(client);
      if (room && room.size === 0) wsRooms.delete(vid);
      const rev = vaultCache.get(vid)?.revision || 0;
      broadcastVaultEvent(vid, {
        type: 'presence',
        revision: rev
      });
    });
  });

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa'
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  const PORT = Number(process.env.PORT) || 3000;
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Vimal Docs server listening on http://0.0.0.0:${PORT}`);
  });
}

startServer().catch(err => {
  console.error('Failed to start Vimal Docs server:', err);
  process.exit(1);
});
