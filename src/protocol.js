export const MessageType = Object.freeze({
  PUSH: 0,
  ACK: 1,
  NACK: 2,
  REGISTER: 3,
  REGISTER_RESULT: 4,
  SUBSCRIBE: 5,
  COMMAND: 6,
  ERROR: 7,
})

export const PayloadFormat = Object.freeze({ RAW: 0, TEXT: 1, PROTOBUF: 2 })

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
  return Buffer.from(bytes)
}

export function decodeVarint(buffer, offset = 0) {
  let value = 0n
  let shift = 0n
  for (let index = offset; index < buffer.length && index < offset + 10; index += 1) {
    const byte = buffer[index]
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

export function encodeFrame(type, payload = Buffer.alloc(0), { format = 0, messageId = null } = {}) {
  const reliable = messageId !== null
  const header = (type << 3) | (reliable ? 4 : 0) | format
  const parts = [Buffer.from([header])]
  if (reliable) parts.push(encodeVarint(messageId))
  if (payload.length) parts.push(payload)
  return Buffer.concat(parts)
}

export function decodeFrame(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 1) throw new Error('Empty frame')
  const header = buffer[0]
  const type = (header >> 3) & 7
  const reliable = (header & 4) !== 0
  const format = header & 3
  let messageId = null
  let offset = 1
  if (reliable || type === MessageType.ACK || type === MessageType.NACK) {
    const decoded = decodeVarint(buffer, offset)
    messageId = decoded.value
    offset = decoded.offset
  }
  return { type, format, messageId, payload: buffer.subarray(offset) }
}

export function textFrame(type, text) {
  return encodeFrame(type, Buffer.from(text, 'utf8'), { format: PayloadFormat.TEXT })
}
