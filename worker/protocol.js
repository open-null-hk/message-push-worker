export const MessageType = Object.freeze({ PUSH: 0, ACK: 1, NACK: 2, REGISTER: 3, REGISTER_RESULT: 4, SUBSCRIBE: 5, COMMAND: 6, ERROR: 7 })
export const ReceiptStatus = Object.freeze({ PENDING: 0, SENT: 1, DELIVERED: 2, EXPIRED: 3, DROPPED_OFFLINE: 4, DROPPED_QUEUE_FULL: 5, FAILED: 6, UNKNOWN: 7 })

export function concatBytes(parts) {
  const length = parts.reduce((sum, part) => sum + part.length, 0)
  const result = new Uint8Array(length)
  let offset = 0
  for (const part of parts) {
    result.set(part, offset)
    offset += part.length
  }
  return result
}

export function encodeVarint(value) {
  let remaining = BigInt(value)
  if (remaining < 0n) throw new Error('Varint must be non-negative')
  const bytes = []
  do {
    let byte = Number(remaining & 0x7fn)
    remaining >>= 7n
    if (remaining) byte |= 0x80
    bytes.push(byte)
  } while (remaining)
  return Uint8Array.from(bytes)
}

export function decodeVarint(bytes, offset = 0) {
  let value = 0n
  let shift = 0n
  for (let index = offset; index < bytes.length && index < offset + 10; index += 1) {
    const byte = bytes[index]
    value |= BigInt(byte & 0x7f) << shift
    if ((byte & 0x80) === 0) {
      const number = Number(value)
      if (!Number.isSafeInteger(number)) throw new Error('Varint exceeds safe integer range')
      return { value: number, offset: index + 1 }
    }
    shift += 7n
  }
  throw new Error('Invalid varint')
}

export function encodeFrame(type, payload = new Uint8Array(), { format = 0, messageId = null } = {}) {
  const reliable = messageId !== null
  const parts = [Uint8Array.of((type << 3) | (reliable ? 4 : 0) | format)]
  if (reliable) parts.push(encodeVarint(messageId))
  if (payload.length) parts.push(payload)
  return concatBytes(parts)
}

export function decodeFrame(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input)
  if (!bytes.length) throw new Error('Empty frame')
  const header = bytes[0]
  const type = (header >> 3) & 7
  const reliable = (header & 4) !== 0
  let messageId = null
  let offset = 1
  if (reliable || type === MessageType.ACK || type === MessageType.NACK) {
    const decoded = decodeVarint(bytes, offset)
    messageId = decoded.value
    offset = decoded.offset
  }
  return { type, format: header & 3, messageId, payload: bytes.subarray(offset) }
}

export function bytesToHex(bytes) {
  return [...bytes].map((byte) => byte.toString(16).padStart(2, '0')).join('')
}

export function hexToBytes(hex, length = 16) {
  if (!new RegExp(`^[0-9a-fA-F]{${length * 2}}$`).test(hex)) throw new Error('Invalid hexadecimal value')
  return Uint8Array.from(hex.match(/.{2}/g).map((value) => Number.parseInt(value, 16)))
}

export function textBytes(value) {
  return new TextEncoder().encode(value)
}

export function textFrame(type, text) {
  return encodeFrame(type, textBytes(text), { format: 1 })
}
