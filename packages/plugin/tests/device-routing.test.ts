import { describe, expect, it, vi } from 'vitest'
import { ConnectionController } from '../src/connection-controller.js'
import type { IdentityStore } from '../src/identity-store.js'
import type { RpcRouter } from '../src/rpc-router.js'
import type { AuthenticatedPeerChannel } from '../src/types.js'

function fakeChannel(connectionId: string, peerDeviceId: string): AuthenticatedPeerChannel {
  return {
    security: { protocol: 'Noise_IK_25519_ChaChaPoly_SHA256', connectionId, membershipId: 'membership-1' },
    peerDeviceId,
    peerIdentityKey: `key-${peerDeviceId}`,
    send: vi.fn(async () => undefined),
    close: vi.fn(async () => undefined),
    onMessage: vi.fn(() => () => undefined),
  }
}

function setup() {
  const calls = new Map<string, ReturnType<typeof vi.fn>>()
  const controller = new ConnectionController(
    { isTrusted: () => true } as unknown as IdentityStore,
    (context) => {
      const deviceCall = vi.fn(async () => ({ ok: true, text: context.peerDeviceId }))
      calls.set(context.peerDeviceId, deviceCall)
      return { handle: vi.fn(), closePeerStreams: vi.fn(async () => undefined), deviceCall } as unknown as RpcRouter
    },
  )
  return { controller, calls }
}

describe('ConnectionController.deviceCall', () => {
  it('routes only to the exact bound, authenticated device', async () => {
    const { controller, calls } = setup()
    await controller.accept(fakeChannel('c-a', 'device-a'))
    await controller.accept(fakeChannel('c-b', 'device-b'))
    await expect(controller.deviceCall('phone.screen', {}, 'device-a')).resolves.toEqual({ ok: true, text: 'device-a' })
    expect(calls.get('device-a')).toHaveBeenCalledWith('phone.screen', {})
    expect(calls.get('device-b')).not.toHaveBeenCalled()
  })

  it('refuses instead of falling back when the bound device is offline', async () => {
    const { controller, calls } = setup()
    await controller.accept(fakeChannel('c-b', 'device-b'))
    await expect(controller.deviceCall('phone.screen', {}, 'device-a')).rejects.toMatchObject({ code: 'DEVICE_OFFLINE' })
    expect(calls.get('device-b')).not.toHaveBeenCalled()
  })

  it('rejects a deviceId that matches no authenticated peer', async () => {
    const { controller, calls } = setup()
    await controller.accept(fakeChannel('c-b', 'device-b'))
    await expect(controller.deviceCall('phone.screen', {}, 'forged-id')).rejects.toMatchObject({ code: 'DEVICE_OFFLINE' })
    expect(calls.get('device-b')).not.toHaveBeenCalled()
  })

  it('requires a bound deviceId', async () => {
    const { controller } = setup()
    await expect(controller.deviceCall('phone.screen', {}, '')).rejects.toMatchObject({ code: 'DEVICE_NOT_BOUND' })
  })
})
