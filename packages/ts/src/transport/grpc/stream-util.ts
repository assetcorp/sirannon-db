export function writeWithBackpressure<T>(
  stream: {
    write(msg: T): boolean
    once(event: string, listener: (...args: unknown[]) => void): unknown
    removeListener(event: string, listener: (...args: unknown[]) => void): unknown
  },
  message: T,
): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const ok = stream.write(message)
    if (ok) {
      resolve()
      return
    }
    const clean = () => {
      stream.removeListener('error', onError)
      stream.removeListener('drain', onDrain)
      stream.removeListener('close', onClose)
      stream.removeListener('end', onClose)
    }
    const onClose = () => {
      clean()
      reject(new Error('The peer closed the stream while a write waited for space'))
    }
    const onDrain = () => {
      clean()
      resolve()
    }
    const onError = (...args: unknown[]) => {
      clean()
      const err = args[0]
      reject(err instanceof Error ? err : new Error(String(err)))
    }
    stream.once('close', onClose)
    stream.once('end', onClose)
    stream.once('drain', onDrain)
    stream.once('error', onError)
  })
}
