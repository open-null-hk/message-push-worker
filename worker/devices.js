import { concatBytes, textBytes } from './protocol.js'

const KEY_VERSION = 1

function equalSecret(a, b) {
  if (a.length !== b.length) return false
  let difference = 0
  for (let index = 0; index < a.length; index += 1) difference |= a[index] ^ b[index]
  return difference === 0
}

export function createDeviceRegistry(secret) {
  if (!secret || secret.length < 32) throw new Error('DEVICE_MASTER_KEY must contain at least 32 characters')
  const keyPromise = crypto.subtle.importKey('raw', textBytes(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign'])

  async function sign(label, data) {
    const key = await keyPromise
    const signature = await crypto.subtle.sign('HMAC', key, concatBytes([textBytes(label), data]))
    return new Uint8Array(signature)
  }

  async function credentialsFor(deviceId) {
    const proof = (await sign('device-proof\0', concatBytes([Uint8Array.of(KEY_VERSION), deviceId]))).slice(0, 16)
    return { keyVersion: KEY_VERSION, deviceId, proof }
  }

  async function issue(nonce) {
    if (nonce.length !== 16) throw new Error('Registration nonce must be 16 bytes')
    const deviceId = await sign('device-id\0', nonce)
    return credentialsFor(deviceId)
  }

  async function verify(payload) {
    if (payload.length !== 49 || payload[0] !== KEY_VERSION) return null
    const deviceId = payload.slice(1, 33)
    const expected = await credentialsFor(deviceId)
    return equalSecret(payload.slice(33), expected.proof) ? expected : null
  }

  function resultPayload(credentials, status = 0) {
    return concatBytes([
      Uint8Array.of(status, credentials.keyVersion),
      credentials.deviceId,
      credentials.proof,
    ])
  }

  return { issue, verify, resultPayload }
}
