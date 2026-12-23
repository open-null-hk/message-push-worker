import http from 'node:http'
import { WebSocketServer } from 'ws'
import { createDeviceRegistry } from './devices.js'
import { MessageHub, ReceiptStatus } from './hub.js'
import { decodeVarint, encodeVarint } from './protocol.js'
import { ByteBudget, RateLimiter } from './rate-limit.js'
import { RenderUsage } from './render-usage.js'

const port = Number(process.env.PORT || 3000)
const allowedOrigins = new Set((process.env.ALLOWED_ORIGINS || 'http://localhost:5173,http://127.0.0.1:5173').split(',').map((value) => value.trim()))
const allowedPushIps = new Set((process.env.PUSH_ALLOWED_IPS || '').split(',').filter(Boolean))
const broadcastEnabled = process.env.BROADCAST_ENABLED === 'true'
const registry = createDeviceRegistry(Buffer.from(process.env.DEVICE_MASTER_KEY || '', 'utf8'))
const limiter = new RateLimiter()
const byteBudget = new ByteBudget(Number(process.env.DAILY_OUTBOUND_BYTES || 50 * 1024 * 1024))
const hub = new MessageHub({ registry, byteBudget, maxConnections: Number(process.env.MAX_CONNECTIONS || 100), broadcastEnabled })
const usage = new RenderUsage({ apiKey: process.env.RENDER_API_KEY, serviceId: process.env.RENDER_SERVICE_ID })

function clientIp(req) {
  return req.headers['x-forwarded-for']?.split(',')[0].trim() || req.socket.remoteAddress || 'unknown'
}

function corsHeaders(req) {
  const origin = req.headers.origin
  if (origin && allowedOrigins.has(origin)) return { 'Access-Control-Allow-Origin': origin, Vary: 'Origin' }
  return {}
}

function send(req, res, status, body, headers = {}) {
  res.writeHead(status, { ...corsHeaders(req), 'X-Content-Type-Options': 'nosniff', ...headers })
  res.end(body)
}

function sendJson(req, res, status, value) {
  const body = JSON.stringify(value)
  send(req, res, status, body, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) })
}

function sendError(req, res, status, message) {
  send(req, res, status, message, { 'Content-Type': 'text/plain; charset=utf-8' })
}

async function readBody(req, limit = 70_000) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > limit) throw Object.assign(new Error('Request body too large'), { status: 413 })
    chunks.push(chunk)
  }
  return Buffer.concat(chunks)
}

function parsePush(body) {
  if (body.length < 2) throw new Error('Invalid push request')
  const control = body[0]
  const targetFlag = control & 3
  const acknowledge = (control & 4) !== 0
  const hasTtl = (control & 8) !== 0
  const hasCollapseKey = (control & 16) !== 0
  const format = (control >> 5) & 3
  if (format === 3) throw new Error('Invalid payload format')
  let offset = 1
  let targetType
  let target
  if (targetFlag === 0) {
    if (body.length < 33) throw new Error('Device target is incomplete')
    targetType = 'device'
    target = body.subarray(1, 33).toString('hex')
    offset = 33
  } else if (targetFlag === 1) {
    targetType = 'topic'
    const decoded = decodeVarint(body, offset)
    target = decoded.value
    offset = decoded.offset
  } else if (targetFlag === 2) {
    targetType = 'broadcast'
    target = null
    if (!broadcastEnabled) throw new Error('Broadcast is disabled')
  } else throw new Error('Invalid target type')

  let ttl = 60
  if (hasTtl) {
    const decoded = decodeVarint(body, offset)
    ttl = decoded.value
    offset = decoded.offset
  }
  if (ttl > 300) throw new Error('TTL must be between 0 and 300 seconds')
  let collapseKey = null
  if (hasCollapseKey) {
    const decoded = decodeVarint(body, offset)
    collapseKey = decoded.value
    offset = decoded.offset
  }
  const payload = body.subarray(offset)
  if (payload.length > 16 * 1024) throw Object.assign(new Error('Payload exceeds 16 KiB'), { status: 413 })
  return { targetType, target, payload, format, ttl, acknowledge, collapseKey }
}

async function handleRequest(req, res) {
  const url = new URL(req.url, 'http://localhost')
  if (req.method === 'OPTIONS') {
    send(req, res, 204, null, {
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
      'Access-Control-Max-Age': '86400',
    })
    return
  }

  if (req.method === 'GET' && url.pathname === '/v1/health') {
    sendJson(req, res, 200, { status: 'ok', time: new Date().toISOString() })
    return
  }
  if (req.method === 'GET' && url.pathname === '/v1/stats') {
    sendJson(req, res, 200, hub.getStats())
    return
  }
  if (req.method === 'GET' && url.pathname === '/v1/status') {
    sendJson(req, res, 200, {
      service: { status: 'ok', version: '0.1.0', time: new Date().toISOString() },
      stats: hub.getStats(),
      bandwidth: await usage.get(),
      instanceHours: { available: false, source: 'Render Dashboard' },
    })
    return
  }

  const ip = clientIp(req)
  if (allowedPushIps.size && !allowedPushIps.has(ip)) {
    sendError(req, res, 403, 'Source IP is not allowed')
    return
  }

  if (req.method === 'POST' && url.pathname === '/v1/messages') {
    if (!limiter.allow(`push:${ip}`, 10)) {
      sendError(req, res, 429, 'Push rate limit exceeded')
      return
    }
    const message = parsePush(await readBody(req))
    const targetKey = message.targetType === 'device' ? `device:${message.target}` : `topic:${message.target}`
    if (!limiter.allow(targetKey, message.targetType === 'device' ? 10 : 30)) {
      sendError(req, res, 429, 'Target rate limit exceeded')
      return
    }
    const result = hub.push(message)
    const response = Buffer.concat([
      Buffer.from([0]),
      Buffer.from(result.receiptId, 'hex'),
      encodeVarint(result.accepted),
    ])
    send(req, res, 202, response, { 'Content-Type': 'application/octet-stream' })
    return
  }

  if (req.method === 'POST' && url.pathname === '/v1/receipts') {
    if (!limiter.allow(`receipt:${ip}`, 30, 5)) {
      sendError(req, res, 429, 'Receipt rate limit exceeded')
      return
    }
    const body = await readBody(req, 16)
    if (body.length !== 16) {
      sendError(req, res, 400, 'Receipt ID must be 16 bytes')
      return
    }
    const receipt = hub.getReceipt(body.toString('hex'))
    send(req, res, 200, Buffer.from([0, receipt.status]), { 'Content-Type': 'application/octet-stream' })
    return
  }

  if (req.method === 'GET' && url.pathname === '/') {
    sendJson(req, res, 200, { name: 'message-push-render', health: '/v1/health', device: '/v1/device' })
    return
  }
  sendError(req, res, 404, 'Not found')
}

const server = http.createServer((req, res) => {
  handleRequest(req, res).catch((error) => {
    if (!res.headersSent) sendError(req, res, error.status || 400, error.message)
  })
})
const wss = new WebSocketServer({ noServer: true, maxPayload: 70_000 })
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost')
  if (url.pathname !== '/v1/device') {
    socket.destroy()
    return
  }
  wss.handleUpgrade(req, socket, head, (ws) => hub.attach(ws, clientIp(req), limiter))
})
server.listen(port, '0.0.0.0', () => console.log(`Message push service listening on ${port}`))

function shutdown() {
  hub.close()
  server.close(() => process.exit(0))
  setTimeout(() => process.exit(0), 5000).unref()
}
process.on('SIGTERM', shutdown)
process.on('SIGINT', shutdown)
