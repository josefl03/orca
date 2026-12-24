// LAB ONLY: this server behind a synthetic relay cell, over the shipped relay transport.
import WebSocket from 'ws'
import type { OrcaRuntimeRpcServer } from '../runtime/rpc/server/runtime-rpc'
import { CloudRelayTransport } from '../runtime/rpc/transports/relay-transport'
import { deriveRelayHostId } from '../runtime/mobile-cloud-relay/director/relay-http-client'

const FAR_FUTURE = 4_102_444_800_000

export function startBenchRelayHost(server: OrcaRuntimeRpcServer, cellUrl: string): void {
  let deviceId = ''
  const relayHostId = deriveRelayHostId(server.getE2EEKeypair()!.publicKey)
  const relay = {
    v: 1 as const,
    directorUrl: 'https://relay.test',
    cellUrl,
    assignmentEpoch: 1,
    relayHostId,
    e2eeFraming: 2 as const
  }
  const installs = new Map<string, never>()
  const control = new WebSocket(`${cellUrl.replace('https:', 'wss:')}/ctl`)
  server.setMobileRelayPairingProvider({
    createPairingRelay: () => Promise.reject(new Error('not in this bench')),
    onDeviceRevokeQueued: () => {},
    provisionRelay: async (_context, params) => {
      const installed = {
        v: 1 as const,
        reqId: params.reqId,
        authorizationMode: 'relay-basis' as const,
        currentVersion: 1,
        resumeExpiresAt: FAR_FUTURE
      }
      installs.set(params.reqId, installed as never)
      return installed
    },
    getEndpoints: async (_context, params) => ({
      v: 1,
      relay,
      ...(params.installReqId
        ? {
            installStatus: installs.has(params.installReqId)
              ? {
                  v: 1,
                  reqId: params.installReqId,
                  state: 'committed',
                  result: installs.get(params.installReqId)!
                }
              : { v: 1, reqId: params.installReqId, state: 'not-found' }
          }
        : {})
    })
  })
  const transport = new CloudRelayTransport({ cellUrl, relayHostId, generation: 1 })
  server
    .getMobileSocketWiring()!
    .attachTransport(transport, (socket) => transport.metadataFor(socket))
  void transport.start()
  // The server's own startup offer replaces an earlier pending one, so pair only when asked.
  const pair = (): void => {
    const offer = server.createPairingOffer({
      address: '127.0.0.1',
      scope: 'runtime',
      name: 'Bench',
      rotate: true
    })
    if (!offer.available) {
      throw new Error('bench relay: no pairing')
    }
    deviceId = offer.deviceId
    server.getDeviceRegistry()!.setRelayBinding(deviceId, {
      relayHostId,
      relayDeviceId: deviceId,
      ownerIdentityKey: 'bench-owner'
    })
    control.send(JSON.stringify({ relay, pairingUrl: offer.pairingUrl }))
  }
  control.on('error', (error) => console.error('[bench relay]', error.message))
  control.on('message', (raw) => {
    if (raw.toString() === 'pair') {
      return pair()
    }
    void transport
      .openConnection({
        connId: raw.toString(),
        connTicket: 'A'.repeat(43),
        kind: 'invite',
        relayDeviceId: deviceId,
        attachDeadlineMs: 5_000
      })
      .catch((error: Error) => console.error('[bench relay]', error.message))
  })
}
