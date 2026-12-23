let cached = null
let cachedAt = 0

async function graphql(token, query, variables) {
  const response = await fetch('https://api.cloudflare.com/client/v4/graphql', {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables }),
  })
  if (!response.ok) throw new Error(`Analytics returned ${response.status}`)
  const result = await response.json()
  if (result.errors?.length) throw new Error(result.errors.map((error) => error.message).join('; '))
  return result.data.viewer.accounts[0]
}

function metric(used, limit) {
  return { available: true, used, limit, remaining: Math.max(0, limit - used), percent: Math.min(100, Number((used / limit * 100).toFixed(1))) }
}

export async function getQuota(env) {
  const fallback = {
    available: false,
    workers: { available: false, limit: 100000 },
    durableObjects: { requests: { available: false, limit: 100000 }, duration: { available: false, limit: 13000 } },
    pages: { buildLimit: 500, used: null },
  }
  if (!env.CF_ANALYTICS_TOKEN || !env.CF_ACCOUNT_ID) return { ...fallback, reason: 'not_configured' }
  if (cached && Date.now() - cachedAt < 300_000) return cached
  const now = new Date()
  const dayStart = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()))
  try {
    const workers = await graphql(env.CF_ANALYTICS_TOKEN, `
      query($accountTag: String!, $start: String!, $end: String!, $scriptName: String!) {
        viewer { accounts(filter: { accountTag: $accountTag }) {
          workersInvocationsAdaptive(limit: 10000, filter: { scriptName: $scriptName, datetime_geq: $start, datetime_leq: $end }) { sum { requests } }
        } }
      }
    `, { accountTag: env.CF_ACCOUNT_ID, start: dayStart.toISOString(), end: now.toISOString(), scriptName: env.WORKER_NAME || 'message-push-worker' })
    const durable = await graphql(env.CF_ANALYTICS_TOKEN, `
      query($accountTag: String!, $date: String!, $scriptName: String!) {
        viewer { accounts(filter: { accountTag: $accountTag }) {
          durableObjectsInvocationsAdaptiveGroups(limit: 1000, filter: { date: $date, scriptName: $scriptName }) { sum { requests } }
          durableObjectsPeriodicGroups(limit: 1000, filter: { date: $date, scriptName: $scriptName }) { sum { cpuTime } }
        } }
      }
    `, { accountTag: env.CF_ACCOUNT_ID, date: dayStart.toISOString().slice(0, 10), scriptName: env.WORKER_NAME || 'message-push-worker' })
    const workerRequests = workers.workersInvocationsAdaptive.reduce((sum, group) => sum + group.sum.requests, 0)
    const durableRequests = durable.durableObjectsInvocationsAdaptiveGroups.reduce((sum, group) => sum + group.sum.requests, 0)
    const nextReset = new Date(dayStart)
    nextReset.setUTCDate(nextReset.getUTCDate() + 1)
    cached = {
      available: true,
      workers: metric(workerRequests, 100000),
      durableObjects: { requests: metric(durableRequests, 100000), duration: { available: false, limit: 13000 } },
      pages: { buildLimit: 500, used: null },
      updatedAt: now.toISOString(),
      nextReset: nextReset.toISOString(),
    }
    cachedAt = Date.now()
    return cached
  } catch (error) {
    return cached ? { ...cached, stale: true } : { ...fallback, reason: 'query_failed', message: error.message }
  }
}
