import type { SQLiteConnection } from '../../core/driver/types.js'
import { SirannonError } from '../../core/errors.js'
import { DEFAULT_MAX_GROUP_SIZE } from '../../core/group-committer.js'
import { confirmedRollback } from '../../core/writer-transaction.js'

type Transaction = <T>(work: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
type Lease = <T>(work: (transaction: Transaction) => Promise<T>) => Promise<T>

interface Unit {
  execute: (conn: SQLiteConnection) => Promise<() => void>
  reject: (error: unknown) => void
}

interface Group {
  units: Unit[]
  size: number
}

/**
 * Commits queued replication statements under one writer lease. Each caller receives its result after SQLite commits.
 * @internal
 */
export class ReplicationGroupCommitter {
  private open: Group | null = null

  constructor(private readonly lease: Lease) {}

  submit<T>(size: number, work: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const unit: Unit = {
        execute: async conn => {
          const value = await work(conn)
          return () => resolve(value)
        },
        reject,
      }
      if (this.open && this.open.size + size <= DEFAULT_MAX_GROUP_SIZE) {
        this.open.units.push(unit)
        this.open.size += size
        return
      }
      const group = { size, units: [unit] }
      this.open = group
      void this.lease(async transaction => {
        if (this.open === group) this.open = null
        await this.commit(transaction, group.units)
      }).catch(error => {
        if (this.open === group) this.open = null
        for (const queued of group.units) queued.reject(error)
      })
    })
  }

  seal(): void {
    this.open = null
  }

  private async commit(transaction: Transaction, units: Unit[]): Promise<void> {
    let firstRunsAlone = false
    if (units.length > 1) {
      let refusedUnit: Unit | undefined
      let refusal: unknown
      try {
        const publish = await transaction(async tx => {
          if (await requiresSeparateCommits(tx)) {
            firstRunsAlone = true
            return [await units[0].execute(tx)]
          }
          const done = []
          for (const unit of units) {
            try {
              done.push(await unit.execute(tx))
            } catch (error) {
              if (
                error instanceof SirannonError &&
                ['QUERY_ERROR', 'FORBIDDEN_SQL', 'REPLICATION_ERROR', 'DATABASE_SIZE_LIMIT'].includes(error.code)
              ) {
                try {
                  await tx.exec('ROLLBACK')
                  refusedUnit = unit
                } catch (rollbackError) {
                  if (
                    rollbackError instanceof Error &&
                    rollbackError.message === 'cannot rollback - no transaction is active'
                  )
                    refusedUnit = unit
                }
              }
              refusal = error
              throw error
            }
          }
          return done
        })
        for (const done of publish) done()
        if (!firstRunsAlone) return
      } catch (error) {
        if (firstRunsAlone) units[0].reject(error)
        else if (refusedUnit) {
          refusedUnit.reject(refusal)
          units = units.filter(unit => unit !== refusedUnit)
        } else if (refusal !== undefined || !confirmedRollback(error)) throw error
      }
    }

    for (const unit of firstRunsAlone ? units.slice(1) : units) {
      try {
        const done = await transaction(unit.execute)
        done()
      } catch (error) {
        unit.reject(error)
      }
    }
  }
}

async function requiresSeparateCommits(conn: SQLiteConnection): Promise<boolean> {
  const defer = await conn.prepare('PRAGMA defer_foreign_keys')
  if (Number((await defer.get<{ defer_foreign_keys: number | bigint }>())?.defer_foreign_keys)) return true
  const stmt = await conn.prepare(
    "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND instr(upper(sql), 'DEFERRABLE') > 0 UNION ALL SELECT 1 FROM temp.sqlite_schema WHERE type = 'table' AND instr(upper(sql), 'DEFERRABLE') > 0 LIMIT 1",
  )
  return !!(await stmt.get())
}
