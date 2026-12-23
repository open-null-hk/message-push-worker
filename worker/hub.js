import { DurableObject } from 'cloudflare:workers'
import { createDeviceRegistry } from './devices.js'
import { bytesToHex, decodeFrame, decodeVarint, encodeFrame, encodeVarint, hexToBytes, MessageType, ReceiptStatus, textFrame } from './protocol.js'

export class MessageHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env)
    this.registry = createDeviceRegistry(env.DEVICE_MASTER_KEY)
    this.sql = ctx.storage.sql
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, status INTEGER, createdAt INTEGER, expiresAt INTEGER);
      CREATE TABLE IF NOT EXISTS queue (id INTEGER PRIMARY KEY AUTOINCREMENT, deviceId TEXT, payload BLOB, format INTEGER, acknowledge INTEGER, messageId INTEGER, receiptId TEXT, expiresAt INTEGER, collapseKey INTEGER, createdAt INTEGER);
      CREATE TABLE IF NOT EXISTS subscriptions (deviceId TEXT, topic INTEGER, PRIMARY KEY (deviceId, topic));
      CREATE TABLE IF NOT EXISTS acks (messageId INTEGER PRIMARY KEY, receiptId TEXT);
      CREATE TABLE IF NOT EXISTS limits (key TEXT PRIMARY KEY, tokens REAL, updatedAt INTEGER, seenAt INTEGER);
      CREATE TABLE IF NOT EXISTS usage (day TEXT PRIMARY KEY, bytes INTEGER);
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER);
    `)
  }

  async fetch(request) {
    const url = new URL(request.url)
    if (url.pathname === '/v1/device') {
      if (request.headers.get('Upgrade') !== 'websocket') return new Response('WebSocket required', { status: 426 })
      if (this.ctx.getWebSockets().length >= Number(this.env.MAX_CONNECTIONS || 100)) return new Response('Busy', { status: 409 })
      const pair = new WebSocketPair()
      const [client, server] = Object.values(pair)
      this.ctx.acceptWebSocket(server)
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
      return new Response(null, { status: 101, webSocket: client })
    }
    if (url.pathname === '/push') return this.push(request)
    if (url.pathname === '/receipt') {
      const id = bytesToHex(new Uint8Array(await request.arrayBuffer()))
      return Response.json({ status: this.getReceipt(id) })
    }
    if (url.pathname === '/stats') return Response.json(this.getStats())
    if (url.pathname === '/rate') {
      const { key, perMinute, burst } = await request.json()
      return Response.json({ allowed: this.allow(key, perMinute, burst) })
    }
    return new Response('Not found', { status: 404 })
  }

  async webSocketMessage(ws, input) {
    if (typeof input === 'string') {
      ws.close(1003, 'Binary required')
      return
    }
    try {
      const frame = decodeFrame(input)
      const state = ws.deserializeAttachment()
      if (!state?.deviceId) {
        if (frame.type !== MessageType.REGISTER) {
          ws.close(1008, 'Register first')
          return
        }
        const credentials = frame.payload.length === 16
          ? await this.registry.issue(frame.payload)
          : await this.registry.verify(frame.payload)
        if (!credentials) {
          ws.close(1008, 'Registration failed')
          return
        }
        const deviceId = bytesToHex(credentials.deviceId)
        for (const other of this.ctx.getWebSockets()) {
          if (other !== ws && other.deserializeAttachment()?.deviceId === deviceId) other.close(4001, 'Replaced')
        }
        ws.serializeAttachment({ deviceId, topics: [], registeredAt: Date.now(), lastSeenAt: Date.now() })
        ws.send(encodeFrame(MessageType.REGISTER_RESULT, this.registry.resultPayload(credentials)))
        await this.flushQueue(deviceId)
        return
      }

      if (frame.type === MessageType.ACK || frame.type === MessageType.NACK) {
        const row = this.sql.exec('SELECT receiptId FROM acks WHERE messageId = ?', frame.messageId).toArray()[0]
        if (row) {
          this.sql.exec('UPDATE receipts SET status = ? WHERE id = ?', frame.type === MessageType.ACK ? ReceiptStatus.DELIVERED : ReceiptStatus.FAILED, row.receiptId)
          this.sql.exec('DELETE FROM acks WHERE messageId = ?', frame.messageId)
        }
        return
      }

      if (frame.type === MessageType.SUBSCRIBE) {
        if (frame.payload.length < 2) throw new Error('Invalid subscription')
        const subscribe = frame.payload[0] === 1
        const { value: topic } = decodeVarint(frame.payload, 1)
        if (subscribe) this.sql.exec('INSERT OR IGNORE INTO subscriptions VALUES (?, ?)', state.deviceId, topic)
        else this.sql.exec('DELETE FROM subscriptions WHERE deviceId = ? AND topic = ?', state.deviceId, topic)
        const topics = this.sql.exec('SELECT topic FROM subscriptions WHERE deviceId = ?', state.deviceId).toArray().map((row) => row.topic)
        ws.serializeAttachment({ ...state, topics, lastSeenAt: Date.now() })
        ws.send(encodeFrame(MessageType.ACK, new Uint8Array(), { messageId: frame.messageId ?? 0 }))
      }
    } catch (error) {
      ws.send(textFrame(MessageType.ERROR, error.message))
    }
  }

  webSocketClose(ws, code, reason) {
    try { ws.close(code, reason) } catch { ws.close() }
  }

  createReceipt() {
    const id = crypto.randomUUID().replaceAll('-', '')
    const now = Date.now()
    this.sql.exec('INSERT INTO receipts VALUES (?, ?, ?, ?)', id, ReceiptStatus.PENDING, now, now + 300_000)
    return id
  }

  nextMessageId() {
    return this.sql.exec("INSERT INTO meta VALUES ('messageSequence', 1) ON CONFLICT(key) DO UPDATE SET value = value + 1 RETURNING value").toArray()[0].value
  }

  async push(request) {
    const targetType = request.headers.get('X-Target-Type')
    const target = request.headers.get('X-Target')
    const ttl = Number(request.headers.get('X-TTL'))
    const acknowledge = request.headers.get('X-Acknowledge') === '1'
    const collapseKeyHeader = request.headers.get('X-Collapse-Key')
    const collapseKey = collapseKeyHeader === null ? null : Number(collapseKeyHeader)
    const format = Number(request.headers.get('X-Format'))
    const payload = new Uint8Array(await request.arrayBuffer())
    const receiptId = this.createReceipt()
    const message = { payload, format, ttl, acknowledge, collapseKey, receiptId, messageId: acknowledge ? this.nextMessageId() : null }
    let deviceIds = []
    if (targetType === 'device') deviceIds = [target]
    else if (targetType === 'topic') deviceIds = this.sql.exec('SELECT deviceId FROM subscriptions WHERE topic = ?', Number(target)).toArray().map((row) => row.deviceId)
    else if (targetType === 'broadcast' && this.env.BROADCAST_ENABLED === 'true') {
      const online = this.ctx.getWebSockets().map((ws) => ws.deserializeAttachment()?.deviceId).filter(Boolean)
      const offline = this.sql.exec('SELECT DISTINCT deviceId FROM subscriptions').toArray().map((row) => row.deviceId)
      deviceIds = [...new Set([...online, ...offline])]
    }
    let accepted = 0
    for (const deviceId of deviceIds) if (await this.deliver(deviceId, message)) accepted += 1
    if (!accepted && this.getReceipt(receiptId) === ReceiptStatus.PENDING) this.setReceipt(receiptId, ReceiptStatus.DROPPED_OFFLINE)
    await this.scheduleAlarm()
    return Response.json({ receiptId, accepted })
  }

  online(deviceId) {
    return this.ctx.getWebSockets().filter((ws) => ws.deserializeAttachment()?.deviceId === deviceId)
  }

  async deliver(deviceId, message) {
    const sockets = this.online(deviceId)
    if (sockets.length) return this.send(sockets[0], message)
    if (message.ttl <= 0) return false
    const now = Date.now()
    if (message.collapseKey !== null) {
      const replaced = this.sql.exec('SELECT receiptId FROM queue WHERE deviceId = ? AND collapseKey = ?', deviceId, message.collapseKey).toArray()
      for (const row of replaced) this.setReceipt(row.receiptId, ReceiptStatus.DROPPED_QUEUE_FULL)
      this.sql.exec('DELETE FROM queue WHERE deviceId = ? AND collapseKey = ?', deviceId, message.collapseKey)
    }
    this.sql.exec(
      'INSERT INTO queue (deviceId, payload, format, acknowledge, messageId, receiptId, expiresAt, collapseKey, createdAt) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
      deviceId, message.payload, message.format, message.acknowledge ? 1 : 0, message.messageId, message.receiptId, now + message.ttl * 1000, message.collapseKey, now,
    )
    await this.pruneQueue(deviceId)
    return true
  }

  async pruneQueue(deviceId) {
    while (true) {
      const row = this.sql.exec('SELECT COUNT(*) count, COALESCE(SUM(LENGTH(payload)), 0) size FROM queue WHERE deviceId = ?', deviceId).toArray()[0]
      if (row.count <= 16 && row.size <= 65_536) break
      const oldest = this.sql.exec('SELECT id, receiptId FROM queue WHERE deviceId = ? ORDER BY createdAt LIMIT 1', deviceId).toArray()[0]
      this.sql.exec('DELETE FROM queue WHERE id = ?', oldest.id)
      this.setReceipt(oldest.receiptId, ReceiptStatus.DROPPED_QUEUE_FULL)
    }
  }

  send(ws, message) {
    const frame = encodeFrame(MessageType.PUSH, message.payload, { format: message.format, messageId: message.messageId })
    if (!this.takeBytes(frame.length)) {
      this.setReceipt(message.receiptId, ReceiptStatus.FAILED)
      return false
    }
    ws.send(frame)
    if (this.getReceipt(message.receiptId) !== ReceiptStatus.DELIVERED) this.setReceipt(message.receiptId, ReceiptStatus.SENT)
    if (message.acknowledge) this.sql.exec('INSERT OR REPLACE INTO acks VALUES (?, ?)', message.messageId, message.receiptId)
    return true
  }

  async flushQueue(deviceId) {
    const ws = this.online(deviceId)[0]
    if (!ws) return
    const rows = this.sql.exec('SELECT * FROM queue WHERE deviceId = ? ORDER BY createdAt', deviceId).toArray()
    for (const row of rows) {
      this.send(ws, {
        payload: new Uint8Array(row.payload), format: row.format, acknowledge: row.acknowledge === 1,
        messageId: row.messageId, receiptId: row.receiptId,
      })
      this.sql.exec('DELETE FROM queue WHERE id = ?', row.id)
    }
  }

  getReceipt(id) {
    return this.sql.exec('SELECT status FROM receipts WHERE id = ?', id).toArray()[0]?.status ?? ReceiptStatus.UNKNOWN
  }

  setReceipt(id, status) {
    this.sql.exec('UPDATE receipts SET status = ? WHERE id = ?', status, id)
  }

  allow(key, perMinute, burst = 2) {
    const now = Date.now()
    const interval = 60_000 / perMinute
    const row = this.sql.exec('SELECT * FROM limits WHERE key = ?', key).toArray()[0]
    let tokens = burst
    if (row) tokens = Math.min(burst, row.tokens + (now - row.updatedAt) / interval)
    if (tokens < 1) {
      this.sql.exec('INSERT INTO limits VALUES (?, ?, ?, ?) ON CONFLICT(key) DO UPDATE SET tokens = ?, updatedAt = ?, seenAt = ?', key, tokens, now, now, tokens, now, now)
      return false
    }
    tokens -= 1
    this.sql.exec('INSERT INTO limits VALUES (?, ?, ?, ?) ON CONFLICT(key) DO UPDATE SET tokens = ?, updatedAt = ?, seenAt = ?', key, tokens, now, now, tokens, now, now)
    return true
  }

  takeBytes(amount) {
    const day = new Date().toISOString().slice(0, 10)
    const limit = Number(this.env.DAILY_OUTBOUND_BYTES || 50 * 1024 * 1024)
    const used = this.sql.exec('SELECT bytes FROM usage WHERE day = ?', day).toArray()[0]?.bytes || 0
    if (used + amount > limit) return false
    this.sql.exec('INSERT INTO usage VALUES (?, ?) ON CONFLICT(day) DO UPDATE SET bytes = ?', day, used + amount, used + amount)
    return true
  }

  getStats() {
    const online = new Set(this.ctx.getWebSockets().map((ws) => ws.deserializeAttachment()?.deviceId).filter(Boolean))
    const queued = this.sql.exec('SELECT COUNT(*) count FROM queue').toArray()[0].count
    const day = new Date().toISOString().slice(0, 10)
    return {
      onlineDevices: online.size,
      activeSockets: this.ctx.getWebSockets().length,
      queuedMessages: queued,
      topics: this.sql.exec('SELECT COUNT(DISTINCT topic) count FROM subscriptions').toArray()[0].count,
      counters: {
        sent: this.sql.exec("SELECT COUNT(*) count FROM receipts WHERE status IN (1, 2)").toArray()[0].count,
        expired: this.sql.exec('SELECT COUNT(*) count FROM receipts WHERE status = 3').toArray()[0].count,
        dropped: this.sql.exec('SELECT COUNT(*) count FROM receipts WHERE status IN (4, 5)').toArray()[0].count,
        registrations: online.size,
        rejected: 0,
      },
      dailyOutboundBytes: this.sql.exec('SELECT bytes FROM usage WHERE day = ?', day).toArray()[0]?.bytes || 0,
      dailyOutboundLimit: Number(this.env.DAILY_OUTBOUND_BYTES || 50 * 1024 * 1024),
      uptimeSeconds: 0,
    }
  }

  async scheduleAlarm() {
    const next = this.sql.exec('SELECT MIN(expiresAt) next FROM queue').toArray()[0]?.next
    if (next) await this.ctx.storage.setAlarm(next)
  }

  async alarm() {
    const now = Date.now()
    const expired = this.sql.exec('SELECT id, receiptId FROM queue WHERE expiresAt <= ?', now).toArray()
    for (const row of expired) {
      this.setReceipt(row.receiptId, ReceiptStatus.EXPIRED)
      this.sql.exec('DELETE FROM queue WHERE id = ?', row.id)
    }
    this.sql.exec('DELETE FROM receipts WHERE expiresAt <= ?', now)
    this.sql.exec('DELETE FROM limits WHERE seenAt < ?', now - 3_600_000)
    await this.scheduleAlarm()
  }
}
