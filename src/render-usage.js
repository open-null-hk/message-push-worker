export class RenderUsage {
  constructor({ apiKey, serviceId }) {
    this.apiKey = apiKey
    this.serviceId = serviceId
    this.cached = null
    this.lastFetch = 0
  }

  async get() {
    if (!this.apiKey || !this.serviceId) {
      return { available: false, reason: 'not_configured', limitGB: 5 }
    }
    if (this.cached && Date.now() - this.lastFetch < 900_000) return this.cached
    try {
      const now = new Date()
      const start = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1))
      const url = new URL('https://api.render.com/v1/metrics/bandwidth')
      url.searchParams.set('resource', this.serviceId)
      url.searchParams.set('startTime', start.toISOString())
      url.searchParams.set('endTime', now.toISOString())
      const response = await fetch(url, {
        headers: { Authorization: `Bearer ${this.apiKey}`, Accept: 'application/json' },
      })
      if (!response.ok) throw new Error(`Render metrics returned ${response.status}`)
      const series = await response.json()
      const usedGB = series.reduce((total, item) =>
        total + item.values.reduce((sum, point) => sum + Number(point.value), 0), 0)
      this.cached = {
        available: true,
        usedGB: Number(usedGB.toFixed(4)),
        limitGB: 5,
        remainingGB: Number(Math.max(0, 5 - usedGB).toFixed(4)),
        percent: Math.min(100, Number((usedGB / 5 * 100).toFixed(1))),
        periodStart: start.toISOString(),
        updatedAt: now.toISOString(),
      }
      this.lastFetch = Date.now()
      return this.cached
    } catch (error) {
      return this.cached
        ? { ...this.cached, stale: true }
        : { available: false, reason: 'query_failed', message: error.message, limitGB: 5 }
    }
  }
}
