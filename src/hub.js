import { randomBytes } from 'node:crypto'
import { WebSocket } from 'ws'
import { decodeFrame, encodeFrame, encodeVarint, decodeVarint, MessageType, textFrame } from './protocol.js'

export const ReceiptStatus = Object.freeze({
  PENDING: 0,
  SENT: 1,
  DELIVERED: 2,
  EXPIRED: 3,
  DROPPED_OFFLINE: 4,
  DROPPED_QUEUE_FULL: 5,
  FAILED: 6,
  UNKNOWN: 7,
})

export class MessageHub {
  constructor({ registry, byteBudget, maxConnections = 100, broadcastEnabled = false }) {
    this.registry = registry
    this.byteBudget = byteBudget
    this.maxConnections = maxConnections
    this.broadcastEnabled = broadcastEnabled
    this.connections = new Map()
    this.sockets = new Set()
    this.subscriptions = new Map()
    this.deviceSubscriptions = new Map()
    this.queues = new Map()
    this.receipts = new Map()
    this.pendingAcks = new Map()
    this.messageSequence = 1
    this.counters = { received: 0, sent: 0, expired: 0, dropped: 0, registrations: 0, rejected: 0 }

    this.heartbeat = setInterval(() => {
      for (const ws of this.sockets) {
        if (!ws.isAlive) {
          ws.terminate()
          continue
        }
        ws.isAlive = false
        ws.ping()
      }
    }, 300_000)
    this.heartbeat.unref()
  }

  attach(ws, ip, limiter) {
    if (this.sockets.size >= this.maxConnections || !limiter.allow(`register:${ip}`, 10, 3)) {
      this.counters.rejected += 1
      ws.close(1013, 'Service busy')
      return
    }
    ws.isAlive = true
    ws.deviceId = null
    ws.registrationTimer = setTimeout(() => {
      if (!ws.deviceId) ws.close(1008, 'Registration required')
    }, 10_000)
    this.sockets.add(ws)

    ws.on('pong', () => { ws.isAlive = true })
    ws.on('message', (data, isBinary) => {
      if (!isBinary) {
        ws.close(1003, 'Binary frames required')
        return
      }
      try {
        this.handleFrame(ws, Buffer.from(data), ip, limiter)
      } catch (error) {
        ws.send(textFrame(MessageType.ERROR, error.message))
      }
    })
    ws.on('close', () => this.detach(ws))
    ws.on('error', () => this.detach(ws))
  }

  handleFrame(ws, data, ip, limiter) {
    const frame = decodeFrame(data)
    if (!ws.deviceId) {
      if (frame.type !== MessageType.REGISTER) {
        ws.close(1008, 'Register first')
        return
      }
      let credentials
      if (frame.payload.length === 16) credentials = this.registry.issue(frame.payload)
      else credentials = this.registry.verify(frame.payload)
      if (!credentials || !limiter.allow(`verify:${ip}`, 10, 3)) {
        this.counters.rejected += 1
        ws.close(1008, 'Registration failed')
        return
      }
      const key = credentials.deviceId.toString('hex')
      const previous = this.connections.get(key)
      if (previous && previous !== ws && previous.readyState === WebSocket.OPEN) previous.close(4001, 'Replaced')
      ws.deviceId = key
      clearTimeout(ws.registrationTimer)
      this.connections.set(key, ws)
      this.counters.registrations += 1
      ws.send(encodeFrame(MessageType.REGISTER_RESULT, this.registry.resultPayload(credentials)))
      this.flushQueue(key)
      return
    }

    if (frame.type === MessageType.ACK || frame.type === MessageType.NACK) {
      const receiptId = this.pendingAcks.get(frame.messageId)
      if (receiptId) {
        const receipt = this.receipts.get(receiptId)
        if (receipt) receipt.status = frame.type === MessageType.ACK ? ReceiptStatus.DELIVERED : ReceiptStatus.FAILED
        this.pendingAcks.delete(frame.messageId)
      }
      return
    }

    if (frame.type === MessageType.SUBSCRIBE) {
      if (frame.payload.length < 2) throw new Error('Invalid subscription')
      const subscribe = frame.payload[0] === 1
      const { value: topic } = decodeVarint(frame.payload, 1)
      this.updateSubscription(ws.deviceId, topic, subscribe)
      ws.send(encodeFrame(MessageType.ACK, Buffer.alloc(0), { messageId: frame.messageId ?? 0 }))
      return
    }

    if (frame.type === MessageType.REGISTER) throw new Error('Already registered')
  }

  detach(ws) {
    clearTimeout(ws.registrationTimer)
    this.sockets.delete(ws)
    if (ws.deviceId && this.connections.get(ws.deviceId) === ws) this.connections.delete(ws.deviceId)
  }

  updateSubscription(deviceId, topic, subscribe) {
    if (subscribe) {
      if (!this.subscriptions.has(topic)) this.subscriptions.set(topic, new Set())
      if (!this.deviceSubscriptions.has(deviceId)) this.deviceSubscriptions.set(deviceId, new Set())
      this.subscriptions.get(topic).add(deviceId)
      this.deviceSubscriptions.get(deviceId).add(topic)
    } else {
      this.subscriptions.get(topic)?.delete(deviceId)
      this.deviceSubscriptions.get(deviceId)?.delete(topic)
    }
  }

  createReceipt(target) {
    const id = randomBytes(16).toString('hex')
    this.receipts.set(id, { id, status: ReceiptStatus.PENDING, target, createdAt: Date.now() })
    if (this.receipts.size > 1000) {
      const oldest = this.receipts.keys().next().value
      this.receipts.delete(oldest)
    }
    return id
  }

  push({ targetType, target, payload, format, ttl, acknowledge, collapseKey }) {
    const receiptId = this.createReceipt(targetType)
    let deviceIds
    if (targetType === 'device') deviceIds = [target]
    else if (targetType === 'topic') deviceIds = [...(this.subscriptions.get(target) || [])]
    else if (this.broadcastEnabled) deviceIds = [...new Set([...this.connections.keys(), ...this.queues.keys()])]
    else deviceIds = []

    const message = {
      payload,
      format,
      ttl,
      acknowledge,
      collapseKey,
      messageId: acknowledge ? this.messageSequence++ : null,
      receiptId,
    }
    let accepted = 0
    for (const deviceId of deviceIds) {
      if (this.deliver(deviceId, message, ttl)) accepted += 1
    }
    if (!accepted) {
      const receipt = this.receipts.get(receiptId)
      if (receipt.status === ReceiptStatus.PENDING) receipt.status = ReceiptStatus.DROPPED_OFFLINE
    }
    return { receiptId, accepted }
  }

  deliver(deviceId, message, ttl) {
    const ws = this.connections.get(deviceId)
    if (ws?.readyState === WebSocket.OPEN) return this.send(deviceId, ws, message)
    if (ttl <= 0) return false

    const queue = this.queues.get(deviceId) || []
    if (message.collapseKey !== null) {
      for (let index = queue.length - 1; index >= 0; index -= 1) {
        if (queue[index].message.collapseKey === message.collapseKey) {
          clearTimeout(queue[index].timer)
          queue.splice(index, 1)
        }
      }
    }
    const queued = { message, timer: null }
    queued.timer = setTimeout(() => {
      const current = this.queues.get(deviceId) || []
      const index = current.indexOf(queued)
      if (index >= 0) current.splice(index, 1)
      if (!current.length) this.queues.delete(deviceId)
      const receipt = this.receipts.get(message.receiptId)
      if (receipt && receipt.status === ReceiptStatus.PENDING) receipt.status = ReceiptStatus.EXPIRED
      this.counters.expired += 1
    }, ttl * 1000)
    queued.timer.unref()
    queue.push(queued)
    while (queue.length > 16 || queue.reduce((sum, item) => sum + item.message.payload.length, 0) > 65_536) {
      const removed = queue.shift()
      clearTimeout(removed.timer)
      const receipt = this.receipts.get(removed.message.receiptId)
      if (receipt) receipt.status = ReceiptStatus.DROPPED_QUEUE_FULL
      this.counters.dropped += 1
    }
    this.queues.set(deviceId, queue)
    return true
  }

  send(deviceId, ws, message) {
    const frame = encodeFrame(MessageType.PUSH, message.payload, {
      format: message.format,
      messageId: message.messageId,
    })
    if (!this.byteBudget.take(frame.length)) {
      const receipt = this.receipts.get(message.receiptId)
      if (receipt) receipt.status = ReceiptStatus.FAILED
      return false
    }
    ws.send(frame)
    const receipt = this.receipts.get(message.receiptId)
    if (receipt && receipt.status !== ReceiptStatus.DELIVERED) receipt.status = ReceiptStatus.SENT
    if (message.acknowledge) this.pendingAcks.set(message.messageId, message.receiptId)
    this.counters.sent += 1
    return true
  }

  flushQueue(deviceId) {
    const ws = this.connections.get(deviceId)
    const queue = this.queues.get(deviceId)
    if (!ws || !queue) return
    for (const item of queue) {
      clearTimeout(item.timer)
      this.send(deviceId, ws, item.message)
    }
    this.queues.delete(deviceId)
  }

  getReceipt(id) {
    return this.receipts.get(id) || { status: ReceiptStatus.UNKNOWN }
  }

  getStats() {
    return {
      onlineDevices: this.connections.size,
      activeSockets: this.sockets.size,
      queuedMessages: [...this.queues.values()].reduce((sum, queue) => sum + queue.length, 0),
      topics: this.subscriptions.size,
      counters: { ...this.counters },
      dailyOutboundBytes: this.byteBudget.used,
      dailyOutboundLimit: this.byteBudget.limit,
      uptimeSeconds: Math.floor(process.uptime()),
    }
  }

  close() {
    clearInterval(this.heartbeat)
    for (const ws of this.sockets) ws.close(1012, 'Service restart')
    for (const queue of this.queues.values()) for (const item of queue) clearTimeout(item.timer)
  }
}
