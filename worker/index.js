import { MessageHub } from './hub.js'
import { bytesToHex, concatBytes, decodeVarint, encodeVarint } from './protocol.js'
import { getQuota } from './usage.js'

export { MessageHub }

function hub(env) {
  return env.HUB.getByName('global')
}

function clientIp(request) {
  return request.headers.get('CF-Connecting-IP') || 'unknown'
}

function origins(env) {
  return new Set((env.ALLOWED_ORIGINS || 'http://localhost:5173,http://127.0.0.1:5173').split(',').map((value) => value.trim()))
}

function cors(request, env) {
  const origin = request.headers.get('Origin')
  return origin && origins(env).has(origin) ? { 'Access-Control-Allow-Origin': origin, Vary: 'Origin' } : {}
}

function respond(request, env, body, { status = 200, type = 'application/json', headers = {} } = {}) {
  return new Response(body, {
    status,
    headers: { ...cors(request, env), 'Content-Type': type, 'X-Content-Type-Options': 'nosniff', ...headers },
  })
}

function json(request, env, value, status = 200) {
  return respond(request, env, JSON.stringify(value), { status })
}

async function bodyBytes(request, limit = 70_000) {
  const length = Number(request.headers.get('Content-Length') || 0)
  if (length > limit) throw Object.assign(new Error('Request body too large'), { status: 413 })
  const bytes = new Uint8Array(await request.arrayBuffer())
  if (bytes.length > limit) throw Object.assign(new Error('Request body too large'), { status: 413 })
  return bytes
}

function parsePush(bytes, env) {
  if (bytes.length < 2) throw new Error('Invalid push request')
  const control = bytes[0]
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
    if (bytes.length < 33) throw new Error('Device target is incomplete')
    targetType = 'device'
    target = bytesToHex(bytes.slice(1, 33))
    offset = 33
  } else if (targetFlag === 1) {
    targetType = 'topic'
    const decoded = decodeVarint(bytes, offset)
    target = String(decoded.value)
    offset = decoded.offset
  } else if (targetFlag === 2) {
    if (env.BROADCAST_ENABLED !== 'true') throw new Error('Broadcast is disabled')
    targetType = 'broadcast'
    target = ''
  } else throw new Error('Invalid target type')
  let ttl = 60
  if (hasTtl) {
    const decoded = decodeVarint(bytes, offset)
    ttl = decoded.value
    offset = decoded.offset
  }
  if (ttl > 300) throw new Error('TTL must be between 0 and 300 seconds')
  let collapseKey = null
  if (hasCollapseKey) {
    const decoded = decodeVarint(bytes, offset)
    collapseKey = decoded.value
    offset = decoded.offset
  }
  const payload = bytes.subarray(offset)
  if (payload.length > 16 * 1024) throw Object.assign(new Error('Payload exceeds 16 KiB'), { status: 413 })
  return { targetType, target, payload, format, ttl, acknowledge, collapseKey }
}

async function allow(env, key, perMinute, burst = 2) {
  const response = await hub(env).fetch('https://hub/rate', {
    method: 'POST', body: JSON.stringify({ key, perMinute, burst }),
  })
  return (await response.json()).allowed
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url)
    try {
      if (request.method === 'OPTIONS') {
        return respond(request, env, null, {
          status: 204,
          headers: { 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Max-Age': '86400' },
        })
      }
      if (request.method === 'GET' && url.pathname === '/v1/health') {
        return json(request, env, { status: 'ok', platform: 'cloudflare', time: new Date().toISOString() })
      }
      if (request.method === 'GET' && url.pathname === '/v1/device') {
        if (!await allow(env, `register:${clientIp(request)}`, 10, 3)) return json(request, env, { error: 'Registration rate limit exceeded' }, 429)
        return hub(env).fetch(request)
      }
      if (request.method === 'GET' && url.pathname === '/v1/stats') {
        const response = await hub(env).fetch('https://hub/stats')
        return respond(request, env, response.body, { headers: { 'Content-Type': 'application/json' } })
      }
      if (request.method === 'GET' && url.pathname === '/v1/status') {
        const response = await hub(env).fetch('https://hub/stats')
        return json(request, env, {
          service: { status: 'ok', platform: 'cloudflare', version: '0.2.0', time: new Date().toISOString() },
          stats: await response.json(),
          quota: await getQuota(env),
        })
      }

      const ip = clientIp(request)
      const allowedIps = new Set((env.PUSH_ALLOWED_IPS || '').split(',').filter(Boolean))
      if (allowedIps.size && !allowedIps.has(ip)) return json(request, env, { error: 'Source IP is not allowed' }, 403)

      if (request.method === 'POST' && url.pathname === '/v1/messages') {
        if (!await allow(env, `push:${ip}`, 10)) return json(request, env, { error: 'Push rate limit exceeded' }, 429)
        const message = parsePush(await bodyBytes(request), env)
        const targetKey = message.targetType === 'device' ? `device:${message.target}` : `topic:${message.target}`
        if (!await allow(env, targetKey, message.targetType === 'device' ? 10 : 30)) return json(request, env, { error: 'Target rate limit exceeded' }, 429)
        const payload = message.payload.buffer.slice(message.payload.byteOffset, message.payload.byteOffset + message.payload.byteLength)
        const result = await hub(env).fetch('https://hub/push', {
          method: 'POST',
          headers: {
            'X-Target-Type': message.targetType,
            'X-Target': message.target,
            'X-TTL': String(message.ttl),
            'X-Acknowledge': message.acknowledge ? '1' : '0',
            ...(message.collapseKey === null ? {} : { 'X-Collapse-Key': String(message.collapseKey) }),
            'X-Format': String(message.format),
          },
          body: payload,
        })
        const data = await result.json()
        const bytes = concatBytes([Uint8Array.of(0), Uint8Array.from(data.receiptId.match(/.{2}/g).map((value) => Number.parseInt(value, 16))), encodeVarint(data.accepted)])
        return respond(request, env, bytes, { status: 202, type: 'application/octet-stream' })
      }

      if (request.method === 'POST' && url.pathname === '/v1/receipts') {
        if (!await allow(env, `receipt:${ip}`, 30, 5)) return json(request, env, { error: 'Receipt rate limit exceeded' }, 429)
        const body = await bodyBytes(request, 16)
        if (body.length !== 16) return json(request, env, { error: 'Receipt ID must be 16 bytes' }, 400)
        const result = await hub(env).fetch('https://hub/receipt', { method: 'POST', body })
        const data = await result.json()
        return respond(request, env, Uint8Array.of(0, data.status), { type: 'application/octet-stream' })
      }

      if (request.method === 'GET' && url.pathname === '/') return json(request, env, { name: 'message-push-worker', health: '/v1/health', device: '/v1/device' })
      return json(request, env, { error: 'Not found' }, 404)
    } catch (error) {
      return json(request, env, { error: error.message }, error.status || 400)
    }
  },
}
