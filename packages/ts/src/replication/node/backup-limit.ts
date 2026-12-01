import { AsyncLocalStorage } from 'node:async_hooks'
import { BackupError } from '../../core/errors.js'

/** Limits concurrent backups across the databases that share a node. @internal */
export class BackupLimit {
  private active = 0
  private readonly waiting = new Set<() => void>()
  private readonly held = new AsyncLocalStorage<{ active: boolean }>()
  constructor(private readonly capacity: number) {}

  async run<T>(copy: () => Promise<T>): Promise<T> {
    if (this.active < this.capacity) this.active++
    else {
      if (this.held.getStore()?.active)
        throw new BackupError('All backup slots are occupied while a backup callback requests another copy')
      await new Promise<void>(resolve => this.waiting.add(resolve))
    }
    const scope = { active: true }
    try {
      return await this.held.run(scope, copy)
    } finally {
      scope.active = false
      const next = this.waiting.values().next().value
      if (next) {
        this.waiting.delete(next)
        next()
      } else this.active--
    }
  }
}
