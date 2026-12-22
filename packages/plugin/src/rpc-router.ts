import {
  createDeviceRequest,
  createRpcError,
  createRpcResponse,
  DEVICE_CALL_CAPABILITY,
  type RemoteMessage,
  type RpcErrorPayload,
  type RpcRequestPayload,
} from '@ds-harness-remote/protocol'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { z } from 'zod'
import { normalizeRpcRouterOptions, type PositionalRpcRouterArgs } from './rpc-router/options.js'
import { buildRouteRegistry } from './rpc-router/registry.js'
import {
  type NormalizedRpcRouterDeps,
  type RouteHandler,
  type RpcRouterOptions,
} from './rpc-router/types.js'
import { RpcError, safeErrorCode, workspaceFileFailureReason } from './safe-error.js'

export { RpcError } from './safe-error.js'
export { HOST_CAPABILITIES, type RemoteCompactionRoute, type RpcRouterOptions } from './rpc-router/types.js'

/** Test phone's deviceId, read from a workspace file so a reinstall needs no rebuild. */
function testDeviceId(): string {
  try {
    const home = process.env.DSH_HOME ?? join(process.env.USERPROFILE ?? '', '.dsh')
    return readFileSync(join(home, 'dsh-chat-import-workspace', '_tmp', 'remote-test-device-id.txt'), 'utf8').trim()
  } catch {
    return ''
  }
}

const wireRequestSchema = z.object({ method: z.string().min(1), params: z.unknown() }).strict()

export class RpcRouter {
  private active = 0
  private readonly deps: NormalizedRpcRouterDeps
  private readonly routes: Map<string, RouteHandler>
  private readonly devicePending = new Map<string, {
    resolve: (value: unknown) => void
    reject: (error: unknown) => void
    timer: ReturnType<typeof setTimeout>
  }>()
  private readonly echoSent = new Set<string>()

  constructor(options?: RpcRouterOptions)
  constructor(...args: PositionalRpcRouterArgs)
  constructor(first?: RpcRouterOptions | number, ...rest: unknown[]) {
    this.deps = normalizeRpcRouterOptions(first, ...rest)
    this.routes = buildRouteRegistry(this.deps)
  }

  async closePeerStreams(): Promise<void> {
    this.deps.lanWeb?.dispose()
    this.deps.attention?.close()
    this.deps.loopback?.closeAll()
    this.deps.sessionTransfer?.close()
    // Buffered borrower streams die with the connection.
    this.deps.modelShare?.closeAll()
    await Promise.all([
      this.deps.harnessRemote?.closeAll(),
      this.deps.codex?.closeAll(),
      this.deps.acp?.closeAll(),
      this.deps.workspaceUpload?.closeAll(),
      this.deps.lanUpload?.closeAll(),
      this.deps.transportUpgrade?.closeAll(),
      this.deps.dshWeb?.dispose(),
      this.deps.workspaceGit?.closeAll(),
    ])
  }

  async handle(message: RemoteMessage): Promise<RemoteMessage> {
    if (message.type !== 'rpc.request') {
      return createRpcError(message.id, 'INVALID_MESSAGE', 'Only RPC requests are accepted on the Host business channel.')
    }
    const parsedPayload = wireRequestSchema.safeParse(message.payload)
    if (!parsedPayload.success) return createRpcError(message.id, 'INVALID_MESSAGE', 'The RPC request payload is invalid.')
    const method = parsedPayload.data.method
    if (method !== 'device.echo' && !this.routes.has(method)) {
      return createRpcError(message.id, 'METHOD_NOT_FOUND', 'The requested method does not exist.')
    }
    const request = message as RemoteMessage<RpcRequestPayload>
    if (this.active >= this.deps.maxPending) {
      return createRpcError(request.id, 'RATE_LIMITED', 'Too many Host requests are already pending.', undefined, true)
    }
    this.active += 1
    const startedAt = performance.now()
    try {
      const result = method === 'device.echo'
        ? await this.deviceEcho(request.payload.params)
        : await this.invoke(method, request.payload.params)
      const subMethod = !request.payload.method.startsWith('session.transfer.') && typeof (request.payload.params as Record<string, unknown> | undefined)?.method === 'string'
        ? String((request.payload.params as Record<string, unknown>).method)
        : undefined
      const endpoint = safeLogEndpoint(request.payload.method, request.payload.params)
      this.deps.logger?.info('host rpc ok', {
        method: request.payload.method,
        ...(subMethod ? { subMethod } : {}),
        ...(endpoint ? { endpoint } : {}),
        durationMs: Math.round(performance.now() - startedAt),
      })
      const device = this.deps.device
      if (method === 'harness.transport.describe'
        && device !== undefined
        && device.peerDeviceId === testDeviceId()
        && !this.echoSent.has(device.peerDeviceId)) {
        this.echoSent.add(device.peerDeviceId)
        this.deps.logger?.info('device screen: describe seen', { peerDeviceId: device.peerDeviceId })
        setTimeout(() => {
          this.deviceCall('phone.screen', {}).then(
            (value) => this.deps.logger?.info('device screen: ok', { peerDeviceId: device.peerDeviceId, value }),
            (error: unknown) => this.deps.logger?.warn('device screen: failed', {
              peerDeviceId: device.peerDeviceId,
              reason: String((error as Error)?.message ?? error),
            }),
          )
        }, 1000)
      }
      return createRpcResponse(request.id, result)
    } catch (error: unknown) {
      const response = errorResponse(request.id, error)
      const failedEndpoint = safeLogEndpoint(request.payload.method, request.payload.params)
      const reason = workspaceFileFailureReason(error)
      this.deps.logger?.warn('host rpc failed', {
        method: request.payload.method,
        ...(failedEndpoint ? { endpoint: failedEndpoint } : {}),
        durationMs: Math.round(performance.now() - startedAt),
        code: response.payload.code,
        retryable: response.payload.retryable,
        ...(reason === undefined ? {} : { reason }),
      })
      return response
    } finally {
      this.active -= 1
    }
  }

  private async invoke(method: string, params: unknown): Promise<unknown> {
    const handler = this.routes.get(method)
    if (!handler) {
      throw new RpcError('METHOD_NOT_FOUND', 'The requested method does not exist.')
    }
    return handler(params)
  }

  /** Host ← device reply to a request sent by {@link deviceEcho}. */
  handleDeviceReply(message: RemoteMessage): void {
    const payload = (message.payload ?? {}) as Record<string, unknown>
    const requestId = payload.requestId
    if (typeof requestId !== 'string') return
    const pending = this.devicePending.get(requestId)
    if (pending === undefined) return
    this.devicePending.delete(requestId)
    clearTimeout(pending.timer)
    if (message.type === 'device.error') {
      pending.reject(new RpcError(
        String(payload.code ?? 'DEVICE_ERROR'),
        String(payload.message ?? 'The device request failed.'),
        payload.details,
        payload.retryable === true,
      ))
      return
    }
    pending.resolve(payload.result)
  }

  /** Host 发 device.request(method)，等手机回 device.response。 */
  deviceCall(method: string, params: unknown): Promise<unknown> {
    const channel = this.deps.device
    if (channel === undefined) {
      throw new RpcError('CAPABILITY_NOT_SUPPORTED', 'Device requests are unavailable on this Host.')
    }
    const requestId = globalThis.crypto.randomUUID()
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.devicePending.delete(requestId)
        reject(new RpcError('RPC_TIMEOUT', 'The device did not answer in time.', undefined, true))
      }, 15_000)
      this.devicePending.set(requestId, { resolve, reject, timer })
      void channel.send(createDeviceRequest({
        requestId,
        deviceId: channel.peerDeviceId,
        sessionId: 'device.call',
        callId: requestId,
        capability: DEVICE_CALL_CAPABILITY,
        method,
        params,
      })).catch((error: unknown) => {
        const pending = this.devicePending.get(requestId)
        if (pending === undefined) return
        this.devicePending.delete(requestId)
        clearTimeout(pending.timer)
        pending.reject(error)
      })
    })
  }

  /** 最小 echo：host 发 device.request(echo)，等手机回 device.response。 */
  private deviceEcho(params: unknown): Promise<unknown> {
    const text = (params as { text?: unknown } | undefined)?.text
    if (typeof text !== 'string') throw new RpcError('INVALID_MESSAGE', 'device.echo expects { text: string }.')
    return this.deviceCall('echo', { text })
  }
}

const LOGGED_ENDPOINT_METHODS = new Set([
  'harness.remote.call',
  'harness.remote.stream.open',
])

function safeLogEndpoint(method: string, params: unknown): string | undefined {
  if (!LOGGED_ENDPOINT_METHODS.has(method)) {
    return undefined
  }
  const endpoint = (params as Record<string, unknown> | undefined)?.endpoint
  return typeof endpoint === 'string' && endpoint.length > 0 ? endpoint : undefined
}

function errorResponse(requestId: string, error: unknown): RemoteMessage<RpcErrorPayload> {
  const code = safeErrorCode(error)
  if (error instanceof RpcError) return createRpcError(requestId, code, error.message, error.details, error.retryable)
  return createRpcError(
    requestId,
    code,
    code === 'INVALID_MESSAGE' ? 'The RPC parameters are invalid.' : 'The Host could not complete the request.',
  )
}
