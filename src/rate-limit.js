export class RateLimiter {
  constructor() {
    this.buckets = new Map()
    this.lastCleanup = Date.now()
  }

  allow(key, perMinute, burst = 2) {
    const now = Date.now()
    this.cleanup(now)
    const interval = 60_000 / perMinute
    let bucket = this.buckets.get(key)
    if (!bucket) {
      bucket = { tokens: burst, updatedAt: now, seenAt: now }
      this.buckets.set(key, bucket)
    }
    bucket.tokens = Math.min(burst, bucket.tokens + (now - bucket.updatedAt) / interval)
    bucket.updatedAt = now
    bucket.seenAt = now
    if (bucket.tokens < 1) return false
    bucket.tokens -= 1
    return true
  }

  cleanup(now) {
    if (now - this.lastCleanup < 60_000) return
    for (const [key, bucket] of this.buckets) {
      if (now - bucket.seenAt > 3_600_000) this.buckets.delete(key)
    }
    this.lastCleanup = now
  }
}

export class ByteBudget {
  constructor(limit) {
    this.limit = limit
    this.day = new Date().toISOString().slice(0, 10)
    this.used = 0
  }

  take(amount) {
    const day = new Date().toISOString().slice(0, 10)
    if (day !== this.day) {
      this.day = day
      this.used = 0
    }
    if (this.used + amount > this.limit) return false
    this.used += amount
    return true
  }
}
