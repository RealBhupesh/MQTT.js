import { describe, it, type TestContext } from 'node:test'
import { once } from 'node:events'
import { type AddressInfo } from 'node:net'
import { assert } from 'chai'
import mqtt, { Store } from '../../src'
import { MqttServer } from './server'

/** A store whose puts stay pending until `release()` is called. */
class HeldPutStore extends Store {
	public held: (() => void)[] = []

	put(...args: Parameters<Store['put']>) {
		this.held.push(() => super.put(...args))
		return this
	}

	/** Runs the pending puts. */
	release() {
		for (const put of this.held.splice(0)) put()
	}
}

async function fixture(t: TestContext) {
	const received: string[] = []
	const server = new MqttServer((peer) => {
		peer.on('connect', () => peer.connack({ returnCode: 0 }))
		peer.on('publish', ({ messageId, payload, qos }) => {
			received.push(payload.toString())
			if (qos === 1) peer.puback({ messageId })
		})
		peer.on('disconnect', () => peer.stream.end())
		peer.on('error', () => {})
	})
	server.listen(0, '127.0.0.1')
	await once(server, 'listening')
	const { port } = server.address() as AddressInfo
	const outgoingStore = new HeldPutStore()
	const client = mqtt.connect({
		host: '127.0.0.1',
		port,
		reconnectPeriod: 0,
		manualConnect: true,
		outgoingStore,
	})
	t.after(() => {
		// never connected: there is no stream to end
		if (client.stream) client.end(true)
		for (const socket of server.connectionList) socket.destroy()
		server.close()
	})
	const connect = async () => {
		client.connect()
		await once(client, 'connect')
	}
	/** Publishes, removes the message before it is stored, then stores it. */
	const publishAndRemove = () => {
		const results: string[] = []
		client.publish('test', 'removed', { qos: 1 }, (err) => {
			results.push(err ? err.message : 'delivered')
		})
		const messageId = client.getLastMessageId()
		client.removeOutgoingMessage(messageId)
		outgoingStore.release()
		return { messageId, results }
	}
	/** Payloads received up to a QoS 1 publish sent now. */
	const receivedSoFar = async () => {
		const last = client.publishAsync('test', 'last', { qos: 1 })
		outgoingStore.release()
		await last
		return received
	}
	return { client, outgoingStore, connect, publishAndRemove, receivedSoFar }
}

describe('removeOutgoingMessage() before the outgoing store has the message', () => {
	it(
		'should not send a message removed while offline',
		{ timeout: 5000 },
		async (t) => {
			const f = await fixture(t)
			const { results } = f.publishAndRemove()
			assert.deepEqual(results, ['Message removed'])
			assert.deepEqual(
				await f.outgoingStore.createStream().toArray(),
				[],
				'the message is not left in the store',
			)

			await f.connect()
			assert.deepEqual(await f.receivedSoFar(), ['last'])
			assert.deepEqual(results, ['Message removed'])
		},
	)

	it(
		'should not send a message removed while connected',
		{ timeout: 5000 },
		async (t) => {
			const f = await fixture(t)
			await f.connect()
			const { results } = f.publishAndRemove()
			assert.deepEqual(results, ['Message removed'])
			assert.deepEqual(
				await f.outgoingStore.createStream().toArray(),
				[],
				'the message is not left in the store',
			)

			assert.deepEqual(await f.receivedSoFar(), ['last'])
			assert.deepEqual(results, ['Message removed'])
		},
	)

	it(
		'should not send a message removed from its cbStorePut callback',
		{ timeout: 5000 },
		async (t) => {
			const f = await fixture(t)
			await f.connect()
			const results: string[] = []
			f.client.publish(
				'test',
				'removed',
				{
					qos: 1,
					cbStorePut: () =>
						f.client.removeOutgoingMessage(
							f.client.getLastMessageId(),
						),
				},
				(err) => {
					results.push(err ? err.message : 'delivered')
				},
			)
			f.outgoingStore.release()

			assert.deepEqual(results, ['Message removed'])
			assert.deepEqual(await f.receivedSoFar(), ['last'])
		},
	)

	it(
		'should not send a message removed while the replay stores it again',
		{ timeout: 5000 },
		async (t) => {
			const f = await fixture(t)
			const results: string[] = []
			f.client.publish('test', 'removed', { qos: 1 }, (err) => {
				results.push(err ? err.message : 'delivered')
			})
			const messageId = f.client.getLastMessageId()
			f.outgoingStore.release()

			const connected = f.connect()
			// the replay marks the message as sent before it sends it
			while (f.outgoingStore.held.length === 0) {
				await new Promise(setImmediate)
			}
			f.client.removeOutgoingMessage(messageId)
			f.outgoingStore.release()
			await connected

			assert.deepEqual(results, ['Message removed'])
			assert.deepEqual(await f.receivedSoFar(), ['last'])
		},
	)

	for (const online of [false, true]) {
		it(
			`should call back once when the store then refuses the message, connected=${online}`,
			{ timeout: 5000 },
			async (t) => {
				const f = await fixture(t)
				if (online) await f.connect()
				let refuse: () => void
				f.outgoingStore.put = (packet, cb) => {
					refuse = () => cb(new Error('store is full'))
					return f.outgoingStore
				}
				const results: string[] = []
				f.client.publish('test', 'removed', { qos: 1 }, (err) => {
					results.push(err.message)
				})
				f.client.removeOutgoingMessage(f.client.getLastMessageId())
				refuse()
				assert.deepEqual(results, ['Message removed'])
				assert.isEmpty(f.client.outgoing)
			},
		)
	}

	it(
		'should call back once when end() comes before the message is stored',
		{ timeout: 5000 },
		async (t) => {
			const f = await fixture(t)
			await f.connect()
			const results: string[] = []
			f.client.publish('test', 'removed', { qos: 1 }, (err) => {
				results.push(err.message)
			})
			f.client.removeOutgoingMessage(f.client.getLastMessageId())
			f.client.stream.destroy()
			await f.client.endAsync()
			assert.lengthOf(results, 1)
		},
	)
})
