/**
 * Minimal JSON-RPC layer: HTTP with batching, failover across endpoints and
 * retries, plus a websocket newHeads subscription that falls back to HTTP
 * polling. Every request is counted so callers can see exactly what they spend.
 */

/** `unlimited`: read the whole response even past maxResponseBytes (requests that can't be split smaller). */
export type RpcRequest = { method: string; params: unknown[]; unlimited?: boolean }

export class RpcError extends Error {
  constructor(
    message: string,
    public code: number | undefined,
    public method: string,
    public data?: unknown,
  ) {
    super(message)
  }
}

/**
 * The endpoint couldn't serve the request at all: network failure, timeout, a non-JSON or error
 * HTTP response, or a provider/account rejection (deactivated app, bad API key, quota). Not a
 * verdict on the request itself (that is an RpcError).
 */
export class RpcTransportError extends Error {}

/**
 * Every endpoint kept failing (transport errors, provider/account errors, or nothing but transient
 * errors) and nothing succeeded for the client's outage window. The message lists each endpoint
 * (redacted) with its last error.
 */
export class RpcUnavailableError extends RpcTransportError {
  constructor(
    message: string,
    /** The last error from each endpoint that was tried (urls redacted). */
    public errors: { url: string; message: string }[],
  ) {
    super(message)
  }
}

export type RpcStats = {
  requests: Record<string, number>
  httpRoundTrips: number
  errors: Record<string, number>
}

/** Masks API keys in RPC URLs (path segments and key-like query values) for logs. */
export const redact = (url: string) => {
  let s = url
  try {
    const u = new URL(url)
    if (u.username || u.password) {
      u.username = '***'
      u.password = ''
      s = u.toString()
    }
  } catch {}
  return s.replace(/(\/v\d\/|\/)([A-Za-z0-9_-]{16,})/g, '$1***').replace(/([?&][^=&]*(?:key|token|secret|auth)[^=&]*=)[^&]+/gi, '$1***')
}

export type HttpClientOptions = {
  urls: string[]
  /** Called when requests move to a different endpoint after a failure. */
  log?: (msg: string) => void
  /** Max requests per JSON-RPC batch. Default 50. */
  maxBatchSize?: number
  retries?: number
  timeoutMs?: number
  /** Max concurrent HTTP requests. Default 8. */
  maxInFlight?: number
  /**
   * Responses larger than this are aborted while downloading and returned as a "response size
   * exceeded" RpcError, so callers can ask for less (e.g. a smaller eth_getLogs range) instead of
   * buffering an unbounded body. Default 32 MiB.
   */
  maxResponseBytes?: number
  /**
   * When no request has succeeded on any endpoint, keep cycling through them (with backoff) for this
   * long before throwing RpcUnavailableError. 0 (default): give up after `retries` attempts.
   */
  outageMs?: number
}

/** The call itself failed (revert): a normal result, never the endpoint's fault. */
const isRevert = (e: RpcError) => e.code === 3 || /revert/i.test(e.message)
/**
 * Provider/account problems (deactivated app, bad API key, quota or billing): the endpoint can't serve
 * anything, so it is treated like a transport failure and requests fail over to the next one.
 */
function isEndpointError(e: RpcError, status: number) {
  if (isDeterministicError(e)) return false
  return (
    status === 401 ||
    status === 402 ||
    status === 403 ||
    /\binactive\b|unauthori[sz]ed|forbidden|authenticat|api[ _-]?key|invalid project|access denied|suspended|monthly|daily request|quota|billing|credits/i.test(e.message)
  )
}

/** Rate limits / overload: always retry with backoff. */
function isRateLimit(e: RpcError) {
  return e.code === 429 || e.code === -32005 || /rate limit|capacity|throughput|too many requests|exceeded its/i.test(e.message)
}
/**
 * Errors that mean "this request is wrong / too big", not "the endpoint is down". Checked before the
 * rate-limit heuristics: Infura answers a too-big eth_getLogs with -32005 "query returned more than
 * 10000 results", and it has to be split, not retried.
 */
function isDeterministicError(e: RpcError) {
  return isRevert(e) || e.code === -32602 || /block range|response size|query returned more|more than [\d,]+ results|log response size/i.test(e.message)
}

/** The body as text, or undefined (download aborted) once it exceeds `max` bytes. */
async function readLimited(res: Response, max: number, abort: AbortController): Promise<string | undefined> {
  const declared = Number(res.headers.get('content-length') ?? NaN)
  if (declared > max) {
    abort.abort()
    return undefined
  }
  if (!res.body) return await res.text()
  const reader = res.body.getReader()
  const parts: Uint8Array[] = []
  let size = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    size += value.byteLength
    if (size > max) {
      abort.abort()
      await reader.cancel().catch(() => {})
      return undefined
    }
    parts.push(value)
  }
  return Buffer.concat(parts).toString('utf8')
}

export class HttpRpc {
  readonly stats: RpcStats = { requests: {}, httpRoundTrips: 0, errors: {} }
  private urls: string[]
  private maxBatchSize: number
  private retries: number
  private timeoutMs: number
  private preferred = 0
  private log?: (msg: string) => void
  private nextId = 1
  private inFlight = 0
  private maxInFlight: number
  private maxResponseBytes: number
  private waiters: (() => void)[] = []
  private outageMs: number
  /** Sends that got a usable answer (a result or a request error) from some endpoint. */
  private okCount = 0
  /** When the current run of failures began, the okCount it began at, and the latest failure. */
  private downSince = 0
  private downAt = -1
  private lastFailAt = 0
  /** Set by stopWaiting(): no more riding out outages (shutdown). */
  private noRideOut = false

  constructor(opts: HttpClientOptions) {
    if (opts.urls.length === 0) throw new Error('at least one RPC url required')
    this.urls = opts.urls
    this.log = opts.log
    this.maxBatchSize = opts.maxBatchSize ?? 50
    this.retries = opts.retries ?? 4
    this.timeoutMs = opts.timeoutMs ?? 30_000
    this.maxInFlight = opts.maxInFlight ?? 8
    this.maxResponseBytes = opts.maxResponseBytes ?? 32 * 1024 * 1024
    this.outageMs = opts.outageMs ?? 0
  }

  /** Stop waiting out outages: requests in flight give up after their normal retries (call on shutdown). */
  stopWaiting() {
    this.noRideOut = true
  }

  /** Restrict requests to these endpoints (e.g. the ones that passed preflight). */
  useUrls(urls: string[]) {
    if (urls.length === 0) throw new Error('at least one RPC url required')
    this.urls = urls
    this.preferred = 0
  }

  /** `failFast`: give up after `retries` even during an outage (for health probes that just want an answer). */
  async request<T = any>(method: string, params: unknown[], opts: { unlimited?: boolean; failFast?: boolean } = {}): Promise<T> {
    const [r] = await this.batch<T>([{ method, params, unlimited: opts.unlimited }], { failFast: opts.failFast })
    if (r instanceof RpcError) throw r
    return r as T
  }

  /** Returns results in order. Per-item RPC errors are returned as RpcError values, not thrown. */
  async batch<T = any>(reqs: RpcRequest[], opts: { failFast?: boolean } = {}): Promise<(T | RpcError)[]> {
    const chunks: RpcRequest[][] = []
    for (let i = 0; i < reqs.length; i += this.maxBatchSize) chunks.push(reqs.slice(i, i + this.maxBatchSize))
    const results = await Promise.all(chunks.map((c) => this.sendWithFailover<T>(c, opts.failFast)))
    return results.flat()
  }

  /** Bounded concurrency across all callers. */
  private async acquire() {
    while (this.inFlight >= this.maxInFlight) await new Promise<void>((r) => this.waiters.push(r))
    this.inFlight++
  }
  private release() {
    this.inFlight--
    this.waiters.shift()?.()
  }

  /**
   * Send a batch. Transport failures, endpoint errors (dead key, inactive app, quota) and responses
   * with nothing but transient errors (every item rate limited / internal error) rotate to the next
   * endpoint. When some items succeed, only the transiently failed ones are retried, on the same
   * endpoint, so successful items aren't re-sent. Request errors (reverts, bad params, range too big)
   * are returned as they are.
   *
   * A request gives up after `retries` failed sends (more for rate limits), unless nothing has
   * succeeded anywhere since it started: then it first tries every endpoint, and, once the client
   * has worked before, keeps cycling through them until the outage is `outageMs` old. Giving up
   * while every endpoint is failing throws RpcUnavailableError.
   */
  private async sendWithFailover<T>(reqs: RpcRequest[], failFast = false): Promise<(T | RpcError)[]> {
    const n = this.urls.length
    const okAtStart = this.okCount
    const out: (T | RpcError | undefined)[] = new Array(reqs.length)
    let pending = reqs.map((_, i) => i)
    // This request's own rotation: other requests moving `preferred` don't make it skip an endpoint.
    let cur = this.preferred % n
    let lastErr: Error | undefined
    // Endpoint whose failure made this request move on (for the failover log).
    let failedIdx: number | undefined
    const lastByUrl = new Map<number, string>()
    for (let attempt = 0; ; attempt++) {
      const idx = cur
      let failure: Error | undefined
      let rateLimited = false
      await this.acquire()
      try {
        const res = await this.send<T>(this.urls[idx]!, pending.map((i) => reqs[i]!))
        const retry: number[] = []
        res.forEach((r, j) => {
          if (r instanceof RpcError && !isDeterministicError(r)) retry.push(j)
        })
        if (retry.length === res.length) {
          // Nothing usable from this endpoint: treat it like it's down for this attempt.
          const first = res[0] as RpcError
          rateLimited = res.some((r) => isRateLimit(r as RpcError))
          res.forEach((r, j) => (out[pending[j]!] = r))
          failure = new RpcTransportError(`${first.message}${first.code !== undefined ? ` (code ${first.code})` : ''}`)
        } else {
          this.okCount++
          res.forEach((r, j) => (out[pending[j]!] = r))
          if (failedIdx !== undefined && failedIdx !== idx && this.preferred !== idx) {
            const why = lastErr ? `: ${lastErr.message}` : ''
            this.log?.(`rpc: now using ${redact(this.urls[idx]!)} (${redact(this.urls[failedIdx]!)} failed${why})`)
          }
          failedIdx = undefined
          this.preferred = idx
          if (retry.length === 0) return out as (T | RpcError)[]
          // Rate limits get extra attempts; other transient errors get `retries`.
          const items = retry.map((j) => res[j] as RpcError)
          const limit = items.some(isRateLimit) ? this.retries + 4 : this.retries
          if (attempt >= limit) return out as (T | RpcError)[]
          pending = retry.map((j) => pending[j]!)
          lastErr = items[0]
        }
      } catch (e) {
        failure = e instanceof RpcTransportError ? e : new RpcTransportError((e as Error).message, { cause: e })
      } finally {
        this.release()
      }
      if (failure) {
        lastErr = failure
        failedIdx = idx
        lastByUrl.set(idx, failure.message)
        const now = Date.now()
        // A new run of failures: something succeeded since the last one, or it's long over.
        if (this.downAt !== this.okCount || now - this.lastFailAt > this.timeoutMs + 15_000) {
          this.downSince = now
          this.downAt = this.okCount
        }
        this.lastFailAt = now
        // Nothing has worked since this request started: the endpoints are down, not this request.
        const down = this.okCount === okAtStart
        const limit = rateLimited ? this.retries + 4 : this.retries
        // When down, every endpoint gets a try before the request gives up.
        const swept = lastByUrl.size >= n
        // Ride out an outage only once the endpoints have worked at all; a client that never got an
        // answer (bad url or key at boot) fails fast.
        const rideOut = !failFast && !this.noRideOut && down && this.okCount > 0 && now - this.downSince < this.outageMs
        if (attempt >= limit && !rideOut && (swept || !down || this.noRideOut)) {
          if (!down) {
            // Others are getting answers: report this request's own failure, as before.
            if (out.every((o) => o !== undefined)) return out as (T | RpcError)[]
            throw failure
          }
          const secs = Math.round((now - this.downSince) / 1000)
          const errors = [...lastByUrl].sort(([a], [b]) => a - b).map(([i, m]) => ({ url: redact(this.urls[i] ?? '?'), message: m.slice(0, 300) }))
          const each = errors.map((x) => `${x.url}: ${x.message}`).join('; ')
          throw new RpcUnavailableError(`all RPC endpoints failing${secs ? ` for ${secs}s` : ''} (${reqs[0]!.method}): ${each}`, errors)
        }
        cur = (idx + 1) % n
      }
      await sleep(backoff(attempt))
    }
  }

  private async send<T>(url: string, reqs: RpcRequest[]): Promise<(T | RpcError)[]> {
    const body = reqs.map((r) => ({ jsonrpc: '2.0', id: this.nextId++, method: r.method, params: r.params }))
    for (const r of reqs) this.stats.requests[r.method] = (this.stats.requests[r.method] ?? 0) + 1
    this.stats.httpRoundTrips++
    const abort = new AbortController()
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body.length === 1 ? body[0] : body),
      signal: AbortSignal.any([abort.signal, AbortSignal.timeout(this.timeoutMs)]),
    })
    // Batches (headers, receipts) are bounded by maxBatchSize; only single requests (eth_getLogs) can be huge.
    const text = reqs.length === 1 && !reqs[0]!.unlimited ? await readLimited(res, this.maxResponseBytes, abort) : await res.text()
    if (text === undefined) {
      // Deterministic for this request: the caller has to ask for less.
      const msg = `response size exceeded ${this.maxResponseBytes} bytes`
      return reqs.map((r) => {
        const key = `${r.method}: ${msg}`
        this.stats.errors[key] = (this.stats.errors[key] ?? 0) + 1
        return new RpcError(msg, undefined, r.method)
      })
    }
    let json: any
    try {
      json = JSON.parse(text)
    } catch {
      throw new RpcTransportError(`HTTP ${res.status} from RPC: ${text.slice(0, 200)}`)
    }
    // Some providers send JSON-RPC errors with a 4xx status; treat those as RPC errors.
    if (!res.ok && !(json && (json.error || Array.isArray(json)))) {
      throw new RpcTransportError(`HTTP ${res.status} from RPC: ${text.slice(0, 200)}`)
    }
    // A single error object for a whole batch (e.g. an inactive app) applies to every item.
    if (!Array.isArray(json)) json = json?.error && body.length > 1 ? body.map((b) => ({ ...json, id: b.id })) : [json]
    const byId = new Map<number, any>(json.map((j: any) => [j.id, j]))
    const items = body.map((b, i) => {
      const j = byId.get(b.id) ?? (json.length === 1 && body.length === 1 ? json[0] : undefined)
      if (!j) return new RpcError('missing response in batch', undefined, reqs[i]!.method)
      if (j.error) {
        // Some providers send a bare string: {"error":"Unauthorized"}.
        const message = String(typeof j.error === 'string' ? j.error : (j.error.message ?? JSON.stringify(j.error)))
        const key = `${reqs[i]!.method}: ${message.slice(0, 60)}`
        this.stats.errors[key] = (this.stats.errors[key] ?? 0) + 1
        return new RpcError(message, typeof j.error === 'object' ? j.error.code : undefined, reqs[i]!.method, j.error.data)
      }
      return j.result as T
    })
    const bad = items.find((r): r is RpcError => r instanceof RpcError && isEndpointError(r, res.status))
    if (bad) throw new RpcTransportError(`endpoint rejected the request (HTTP ${res.status}${bad.code !== undefined ? `, code ${bad.code}` : ''}): ${bad.message}`)
    return items
  }
}

export type RawHeader = {
  number: string
  hash: `0x${string}`
  parentHash: `0x${string}`
  timestamp: string
  logsBloom?: `0x${string}`
  /** Set on heads delivered by the websocket: the HTTP endpoint may not have this block yet. */
  fromWs?: true
}

/**
 * Follows new heads over a websocket. If the socket fails repeatedly (or no
 * ws url is given) it polls `eth_getBlockByNumber("latest")` over HTTP and
 * keeps trying to restore the websocket in the background.
 */
export type HeadProbe = { kind: 'advanced'; number: bigint } | { kind: 'quiet'; number: bigint } | { kind: 'error'; message: string }

export class HeadWatcher {
  private ws?: WebSocket
  private pollTimer?: ReturnType<typeof setInterval>
  private reconnectTimer?: ReturnType<typeof setTimeout>
  private stopped = false
  private wsFailures = 0
  private lastHeadAt = 0
  private staleTimer?: ReturnType<typeof setInterval>
  /** Highest head number seen from any source. */
  private highest = -1n
  /** Highest head the current socket is known to be caught up to (its heads, plus the catch-up poll at subscribe). */
  private wsHighest = -1n
  private watchdogBusy = false
  mode: 'ws' | 'http' = 'http'
  wsMessages = 0

  constructor(
    private http: HttpRpc,
    private wsUrl: string | undefined,
    private onHead: (h: RawHeader) => void,
    private opts: {
      pollingIntervalMs: number
      staleAfterMs: number
      log: (msg: string) => void
      /** Every RPC endpoint has been failing for the client's outage window. */
      onUnavailable?: (e: RpcUnavailableError) => void
    },
  ) {}

  start() {
    this.opts.log(this.wsUrl ? `following head over websocket ${redact(this.wsUrl)}` : `following head by polling http every ${this.opts.pollingIntervalMs}ms (no ws url)`)
    if (this.wsUrl) this.connect()
    else this.startPolling()
    // Watchdog: a websocket can silently stop delivering. If no head arrives for `staleAfterMs`,
    // ask the HTTP RPC for its head. Same block: the chain is just quiet (some L2s only make blocks
    // when there are transactions), so keep the socket. Newer block or a failed check: recycle it.
    this.staleTimer = setInterval(async () => {
      if (this.watchdogBusy || this.mode !== 'ws' || Date.now() - this.lastHeadAt <= this.opts.staleAfterMs) return
      this.watchdogBusy = true
      const ws = this.ws
      try {
        const r = await this.probe()
        // Stopped, or the socket was replaced meanwhile: this check is about an old one.
        if (this.stopped || this.mode !== 'ws' || this.ws !== ws) return
        // Compared with what this socket delivered, not `highest`: another probe (the status line,
        // a poll) may already have fetched a block the socket missed.
        if (r.kind !== 'error' && r.number <= this.wsHighest) {
          this.lastHeadAt = Date.now()
          return
        }
        this.opts.log(r.kind === 'error' ? `websocket silent and rpc head check failed (${r.message}), recycling` : 'websocket stale (rpc has newer blocks), recycling')
        ws?.close()
      } finally {
        this.watchdogBusy = false
      }
    }, this.opts.staleAfterMs)
  }

  stop() {
    this.stopped = true
    this.ws?.close()
    clearInterval(this.pollTimer)
    clearInterval(this.staleTimer)
    clearTimeout(this.reconnectTimer)
  }

  /**
   * Fetch the head over HTTP and deliver it. 'advanced': newer than any head seen so far;
   * 'quiet': the chain has made no block since; 'error': the request failed.
   */
  async probe(): Promise<HeadProbe> {
    try {
      const h = await this.http.request<RawHeader>('eth_getBlockByNumber', ['latest', false], { failFast: true })
      if (!h) return { kind: 'error', message: 'no latest block' }
      const number = BigInt(h.number)
      const advanced = number > this.highest
      this.deliver(h)
      return advanced ? { kind: 'advanced', number } : { kind: 'quiet', number }
    } catch (e) {
      return { kind: 'error', message: (e as Error).message }
    }
  }

  private deliver(h: RawHeader) {
    const n = BigInt(h.number)
    if (n > this.highest) this.highest = n
    this.onHead(h)
  }

  private connect() {
    if (this.stopped) return
    const ws = new WebSocket(this.wsUrl!)
    this.ws = ws
    let subscribed = false
    ws.onopen = () => {
      ws.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_subscribe', params: ['newHeads'] }))
    }
    ws.onmessage = (m) => {
      this.wsMessages++
      const d = JSON.parse(String(m.data))
      if (d.id === 1) {
        if (d.error) {
          this.opts.log(`newHeads subscription rejected: ${d.error.message}`)
          ws.close()
          return
        }
        subscribed = true
        this.wsFailures = 0
        this.mode = 'ws'
        this.lastHeadAt = Date.now()
        clearInterval(this.pollTimer)
        this.pollTimer = undefined
        this.opts.log('websocket subscribed to newHeads')
        // Catch anything produced while we were connecting; the socket is caught up to that point.
        this.wsHighest = this.highest
        void this.pollOnce().then((n) => {
          // The polled head, not `highest`: a status probe may have fetched a newer one meanwhile.
          if (this.ws === ws && n !== undefined && n > this.wsHighest) this.wsHighest = n
        })
        return
      }
      if (d.method === 'eth_subscription' && d.params?.result) {
        this.lastHeadAt = Date.now()
        const n = BigInt(d.params.result.number)
        if (n > this.wsHighest) this.wsHighest = n
        this.deliver({ ...d.params.result, fromWs: true })
      }
    }
    ws.onerror = () => {}
    ws.onclose = () => {
      if (this.stopped) return
      if (!subscribed) this.wsFailures++
      this.startPolling()
      const delay = Math.min(60_000, 1000 * 2 ** Math.min(this.wsFailures, 6))
      this.opts.log(`websocket closed, http polling; reconnect in ${delay}ms`)
      this.reconnectTimer = setTimeout(() => this.connect(), delay)
    }
  }

  private startPolling() {
    this.mode = 'http'
    if (this.pollTimer) return
    this.pollOnce()
    this.pollTimer = setInterval(() => this.pollOnce(), this.opts.pollingIntervalMs)
  }

  private polling?: Promise<bigint | undefined>
  /** While the RPC is failing a poll can take minutes; callers share the one in flight instead of stacking up. */
  private pollOnce(): Promise<bigint | undefined> {
    return (this.polling ??= this.poll().finally(() => (this.polling = undefined)))
  }
  private async poll(): Promise<bigint | undefined> {
    try {
      const h = await this.http.request<RawHeader>('eth_getBlockByNumber', ['latest', false])
      if (h) this.deliver(h)
      return h ? BigInt(h.number) : undefined
    } catch (e) {
      if (this.stopped) return
      this.opts.log(`poll failed: ${(e as Error).message}`)
      if (e instanceof RpcUnavailableError) this.opts.onUnavailable?.(e)
    }
  }
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
const backoff = (attempt: number) => Math.min(10_000, 250 * 2 ** attempt) + Math.random() * 100
export const hex = (n: number | bigint) => `0x${n.toString(16)}`
