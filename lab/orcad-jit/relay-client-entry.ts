// LAB ONLY: a synthetic TLS relay cell on loopback, and a client paired over it alone.
import { randomBytes, randomUUID } from 'node:crypto'
import { createServer as createPlainServer } from 'node:http'
import { createServer } from 'node:https'
import { WebSocketServer, type WebSocket } from 'ws'
import { createCellSplicer } from '../../src/main/runtime/rpc/testing/relay-cell-stand-in'
import { RemoteRuntimeSharedControlConnection } from '../../src/shared/remote-runtime/control/remote-runtime-shared-control-connection'
import { setRemoteRuntimeOneLink } from '../../src/shared/remote-runtime/control/remote-runtime-one-link'
import {
  relayRuntimeChannelOpener,
  runtimeRelayLinkEntry
} from '../../src/shared/remote-runtime/control/remote-runtime-relay-authenticated-channel'
import { RelayRuntimeDialMemory } from '../../src/shared/remote-runtime/control/remote-runtime-relay-dial-memory'
import { parsePairingCode } from '../../src/shared/remote-runtime/pairing/pairing'
import { pairedRuntimeConnectionFromOffer } from '../../src/shared/remote-runtime/pairing/paired-runtime-connection'
import { runtimeRelayEndpoint } from '../../src/shared/remote-runtime/pairing/runtime-relay-endpoint'
import { NODE_RELAY_CLIENT_PLATFORM } from '../../src/shared/remote-runtime/relay/client/node/node-relay-client-platform'
import type { SharedHostLinkEntry } from '../../src/shared/remote-runtime/relay/client/shared-host-relay-link'

export * from './client-entry'
const FAR_FUTURE = 4_102_444_800_000

export async function startBenchCell(key: string, cert: string) {
  const http = createServer({ key, cert })
  const wss = new WebSocketServer({ server: http, maxPayload: 8 * 1024 * 1024 })
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', () => resolve()))
  const address = http.address()
  const port = typeof address === 'object' && address ? address.port : 0
  // Only the server's own leg is measured over TLS; the client dials plain loopback.
  const plain = createPlainServer()
  await new Promise<void>((resolve) => plain.listen(0, '127.0.0.1', () => resolve()))
  plain.on('upgrade', (request, socket, head) =>
    wss.handleUpgrade(request, socket, head, (client) => wss.emit('connection', client, request))
  )
  const plainAddress = plain.address()
  const plainPort = typeof plainAddress === 'object' && plainAddress ? plainAddress.port : 0
  const splicer = createCellSplicer()
  const waiters = new Map<string, (host: WebSocket) => void>()
  let control: WebSocket | null = null
  let count = 0
  let named: (value: { relay: never; pairingUrl: string }) => void = () => {}
  let connected = (): void => {}
  const online = new Promise<void>((resolve) => (connected = resolve))
  const host = new Promise<{ relay: never; pairingUrl: string }>((resolve) => (named = resolve))
  wss.on('connection', (socket, request) => {
    const path = request.url ?? ''
    if (path === '/ctl') {
      control = socket
      connected()
      socket.once('message', (raw) => named(JSON.parse(raw.toString())))
      return
    }
    if (path.startsWith('/v1/host/data/')) {
      socket.once('message', () => waiters.get(path.split('/').at(-1)!)?.(socket))
      return
    }
    socket.once('message', () => {
      const connId = `connection-${++count}`
      waiters.set(connId, (data) => {
        socket.send(
          JSON.stringify({
            type: 'relay-hello',
            ok: true,
            credentialKind: 'invite',
            leaseExpiresAt: FAR_FUTURE
          })
        )
        splicer.splice(socket, data)
      })
      control?.send(connId)
    })
  })
  return {
    url: `https://127.0.0.1:${port}`,
    pair: async () => {
      await online
      control?.send('pair')
      return host
    },
    clientUrl: `ws://127.0.0.1:${plainPort}`,
    limits: splicer.limitCloses
  }
}

export async function pairOverBenchCell(
  name: string,
  cell: Awaited<ReturnType<typeof startBenchCell>>
) {
  const { relay, pairingUrl } = await cell.pair()
  const direct = pairedRuntimeConnectionFromOffer(parsePairingCode(pairingUrl)!)
  const connection = {
    ...direct,
    endpoint: runtimeRelayEndpoint({
      ...(relay as object),
      inviteToken: 'I'.repeat(43),
      inviteExpiresAt: FAR_FUTURE
    } as never)
  }
  let entry: SharedHostLinkEntry | undefined = runtimeRelayLinkEntry(connection) ?? undefined
  const memory = new RelayRuntimeDialMemory()
  const link = new RemoteRuntimeSharedControlConnection(connection, {
    environmentId: name,
    binaryChannels: true,
    appHeartbeat: {},
    openChannel: (clientCapabilities: readonly string[]) =>
      relayRuntimeChannelOpener(connection, {
        platform: {
          ...NODE_RELAY_CLIENT_PLATFORM,
          createSocket: (url, events) =>
            NODE_RELAY_CLIENT_PLATFORM.createSocket(
              url.replace(/^wss:\/\/[^/]+/, cell.clientUrl),
              events
            )
        },
        store: { entry: () => entry, save: (next) => void (entry = next) },
        clientCapabilities,
        randomBytes: (length) => new Uint8Array(randomBytes(length)),
        newId: randomUUID,
        memory
      })
  })
  setRemoteRuntimeOneLink(name, connection, () => link)
  return { link, connection }
}
