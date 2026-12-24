import { describe, it, type TestContext } from 'node:test'
import { once } from 'node:events'
import { type AddressInfo } from 'node:net'
import { assert } from 'chai'
import mqtt, {
	Store,
	UniqueMessageIdProvider,
	type IClientOptions,
} from '../../src'
import { MqttServer } from './server'

/** A store whose deletes stay pending until `release()` is called. */
class HeldDeleteStore extends Store {
	public held: (() => void)[] = []

	del(...args: Parameters<Store['del']>) {
		this.held.push(() => super.del(...args))
		return this
	}

	release() {
		for (const del of this.held.splice(0)) del()
	}
}

/** The server acks on every connection but the second one. */
async function fixture(t: TestContext, options: IClientOptions) {
	const received: string[] = []
	let connections = 0
	const server = new MqttServer((peer) => {
		const connection = ++connections
		const answers = connection !== 2
		peer.on('connect', () => {
			peer.connack({ returnCode: 0, sessionPresent: connection > 1 })
		})
		peer.on('publish', ({ messageId, payload, qos }) => {
			received.push(payload.toString())
			if (!answers) return
			if (qos === 1) peer.puback({ messageId })
			else peer.pubrec({ messageId })
		})
		peer.on('pubrel', ({ messageId }) => {
			if (answers) peer.pubcomp({ messageId })
		})
		peer.on('disconnect', () => peer.stream.end())
		peer.on('error', () => {})
	})
	server.listen(0, '127.0.0.1')
	await once(server, 'listening')
	const { port } = server.address() as AddressInfo
	const outgoingStore = new HeldDeleteStore()
	const client = mqtt.connect({
		host: '127.0.0.1',
		port,
		clientId: 'slow-store-delete',
		clean: false,
		reconnectPeriod: 10,
		outgoingStore,
		...options,
	})
	t.after(() => {
		client.end(true)
		for (const socket of server.connectionList) socket.destroy()
		server.close()
	})
	await once(client, 'connect')

	/** Resolves once `count` acked messages wait for their delete. */
	const deletesHeld = async (count: number) => {
		while (outgoingStore.held.length < count) {
			await once(client, 'packetreceive')
			await new Promise(setImmediate)
		}
	}
	/** Drops the connection. */
	const drop = async () => {
		const closed = once(client, 'close')
		client.stream.destroy()
		await closed
	}
	/** Waits for the CONNACK of the next connection and for its replay. */
	const reconnected = async () => {
		await once(client, 'packetreceive')
		await new Promise((resolve) => {
			setTimeout(resolve, 20)
		})
	}
	return { client, outgoingStore, received, deletesHeld, drop, reconnected }
}

describe('acked messages the outgoing store is still deleting', () => {
	it(
		'should not give their message id to a new publish',
		{ timeout: 5000 },
		async (t) => {
			const { client, outgoingStore, received, ...f } = await fixture(t, {
				messageIdProvider: new UniqueMessageIdProvider(),
			})
			client.publish('test', 'first', { qos: 2 })
			client.publish('test', 'second', { qos: 2 })
			await f.deletesHeld(2)
			await f.drop()
			await f.reconnected()
			await f.drop()

			const published = client.publishAsync('test', 'new', { qos: 2 })
			assert.notInclude([1, 2], client.getLastMessageId())

			outgoingStore.release()
			await f.reconnected()
			await f.deletesHeld(1)
			outgoingStore.release()
			await published
			assert.deepEqual(received, ['first', 'second', 'new'])
		},
	)

	it(
		'should not resend them, so that end() calls back',
		{ timeout: 5000 },
		async (t) => {
			const { client, outgoingStore, received, ...f } = await fixture(
				t,
				{},
			)
			client.publish('test', 'acked', { qos: 1 })
			await f.deletesHeld(1)
			await f.drop()
			await f.reconnected()
			outgoingStore.release()
			await f.drop()
			await f.reconnected()

			assert.isEmpty(client.outgoing)
			await client.endAsync()
			assert.deepEqual(received, ['acked'])
		},
	)

	it(
		'should send a message with the same id from another store',
		{ timeout: 5000 },
		async (t) => {
			const { client, received, ...f } = await fixture(t, {})
			client.publish('test', 'acked', { qos: 1 })
			await f.deletesHeld(1)
			const messageId = client.getLastMessageId()
			await client.endAsync(true)

			const outgoingStore = new Store()
			outgoingStore.put(
				{
					cmd: 'publish',
					topic: 'test',
					payload: 'other store',
					qos: 1,
					retain: false,
					dup: true,
					messageId,
				},
				() => {},
			)
			client.reconnect({ incomingStore: new Store(), outgoingStore })
			await f.reconnected()
			assert.deepEqual(received, ['acked', 'other store'])
		},
	)
})
