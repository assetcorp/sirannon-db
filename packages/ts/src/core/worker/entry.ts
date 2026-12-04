import { type MessagePort, parentPort, workerData } from 'node:worker_threads'
import { SirannonError } from '../errors.js'
import { serveWriter } from './session.js'

if (!parentPort) throw new SirannonError('Writer worker started outside a worker thread', 'WRITER_WORKER_NO_PORT')
if (workerData?.shared === true) parentPort.on('message', (port: MessagePort) => serveWriter(port))
else serveWriter(parentPort)
