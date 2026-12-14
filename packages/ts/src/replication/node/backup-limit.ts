import { AsyncLocalStorage } from 'node:async_hooks'
import { createHash } from 'node:crypto'
import type { Database } from '../../core/database.js'
import { BackupError } from '../../core/errors.js'

export class BackupLimit {
  private active = 0
  private readonly waiting = new Set<() => void>()
  private readonly held = new AsyncLocalStorage<{ active: boolean }>()
  constructor(private readonly capacity: number) {}

  share(db: Database, groupId: string): void {
    const phase = createHash('sha256').update(groupId).digest().readUInt32BE() / 2 ** 32
    db.shareBackupLimit(work => this.run(work), phase)
  }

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
