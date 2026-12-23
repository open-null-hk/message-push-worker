import { createHmac, timingSafeEqual } from 'node:crypto'

const KEY_VERSION = 1

function digest(masterKey, label, data) {
  return createHmac('sha256', masterKey).update(label).update(data).digest()
}

export function createDeviceRegistry(masterKey) {
  if (!masterKey || masterKey.length < 32) throw new Error('DEVICE_MASTER_KEY must contain at least 32 bytes')

  function issue(nonce) {
    if (nonce.length !== 16) throw new Error('Registration nonce must be 16 bytes')
    const deviceId = digest(masterKey, Buffer.from('device-id\0'), nonce)
    return credentialsFor(deviceId)
  }

  function credentialsFor(deviceId) {
    const proof = digest(
      masterKey,
      Buffer.from('device-proof\0'),
      Buffer.concat([Buffer.from([KEY_VERSION]), deviceId]),
    ).subarray(0, 16)
    return { keyVersion: KEY_VERSION, deviceId, proof }
  }

  function verify(payload) {
    if (payload.length !== 49) return null
    const keyVersion = payload[0]
    if (keyVersion !== KEY_VERSION) return null
    const deviceId = payload.subarray(1, 33)
    const providedProof = payload.subarray(33)
    const expected = credentialsFor(deviceId)
    return timingSafeEqual(providedProof, expected.proof) ? expected : null
  }

  function resultPayload(credentials, status = 0) {
    return Buffer.concat([
      Buffer.from([status, credentials.keyVersion]),
      credentials.deviceId,
      credentials.proof,
    ])
  }

  return { issue, verify, resultPayload }
}
