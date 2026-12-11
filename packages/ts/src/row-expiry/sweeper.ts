import type { ExpirySweep, ExpirySweepTarget } from '../core/row-expiry/types.js'
import type { ExpiryRuleRow, ExpiryUnit } from '../core/system-catalog/expiry-rules-table.js'

const SWEEP_BATCH_ROWS = 1_000
const MAX_SWEEP_WAIT_MS = 60_000
const MIN_SWEEP_WAIT_MS = 10
const MILLISECONDS_PER_SECOND = 1_000
const LOWEST_REAL = -Number.MAX_VALUE

interface SweepPlan {
  unit: ExpiryUnit
  deleteSql: string
  earliestSql: string
}

function quoted(identifier: string): string {
  return `"${identifier.replaceAll('"', '""')}"`
}

function nowIn(unit: ExpiryUnit): number {
  const now = Date.now()
  return unit === 'seconds' ? now / MILLISECONDS_PER_SECOND : now
}

/**
 * Deletes the expired rows of one database in sweeps, and schedules each sweep for the earliest expiry time that
 * remains, waiting at most 60 seconds between sweeps.
 *
 * @internal
 */
export class ExpirySweeper implements ExpirySweep {
  private timer: ReturnType<typeof setTimeout> | null = null
  private sweeping: Promise<void> | null = null
  private stopped = false

  constructor(private readonly target: ExpirySweepTarget) {
    this.schedule(0)
  }

  async stop(): Promise<void> {
    this.stopped = true
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    await this.sweeping
  }

  private schedule(delayMs: number): void {
    if (this.stopped) return
    const timer = setTimeout(this.fire, delayMs) as ReturnType<typeof setTimeout> & { unref?: () => void }
    timer.unref?.()
    this.timer = timer
  }

  private readonly fire = (): void => {
    this.timer = null
    this.sweeping = this.sweep().finally(() => {
      this.sweeping = null
    })
  }

  private async sweep(): Promise<void> {
    let delayMs = MAX_SWEEP_WAIT_MS
    try {
      delayMs = await this.sweepExpiredRows()
    } catch {
      delayMs = MAX_SWEEP_WAIT_MS
    }
    this.schedule(delayMs)
  }

  private async sweepExpiredRows(): Promise<number> {
    const plans: SweepPlan[] = []
    for (const rule of await this.target.readRules()) {
      const plan = await this.planFor(rule)
      if (plan !== null) plans.push(plan)
    }
    let pending = plans
    while (pending.length > 0) {
      const unfinished: SweepPlan[] = []
      for (const plan of pending) {
        if (this.stopped) return MAX_SWEEP_WAIT_MS
        const deleted = await this.target.deleteBatch(plan.deleteSql, [nowIn(plan.unit)])
        if (deleted === null) return MAX_SWEEP_WAIT_MS
        if (deleted >= SWEEP_BATCH_ROWS) unfinished.push(plan)
      }
      pending = unfinished
    }
    return this.waitForEarliestExpiry(plans)
  }

  private async waitForEarliestExpiry(plans: readonly SweepPlan[]): Promise<number> {
    let earliestMs = Number.POSITIVE_INFINITY
    for (const plan of plans) {
      const rows = await this.target.query<{ expires: number | bigint | null }>(plan.earliestSql, [LOWEST_REAL])
      const expires = rows[0]?.expires
      if (expires === undefined || expires === null) continue
      const expiresMs = plan.unit === 'seconds' ? Number(expires) * MILLISECONDS_PER_SECOND : Number(expires)
      earliestMs = Math.min(earliestMs, expiresMs)
    }
    return Math.min(MAX_SWEEP_WAIT_MS, Math.max(MIN_SWEEP_WAIT_MS, earliestMs - Date.now()))
  }

  private async planFor(rule: ExpiryRuleRow): Promise<SweepPlan | null> {
    const listed = await this.target.query<{ withoutRowid: number | bigint }>(
      "SELECT wr AS withoutRowid FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name = ?",
      [rule.table],
    )
    if (listed.length === 0) return null
    let keys = ['rowid']
    if (Number(listed[0].withoutRowid) === 1) {
      const primaryKey = await this.target.query<{ name: string }>(
        'SELECT name AS name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk',
        [rule.table],
      )
      keys = primaryKey.map(row => quoted(row.name))
      if (keys.length === 0) return null
    }
    const table = quoted(rule.table)
    const column = quoted(rule.column)
    const key = keys.length === 1 ? keys[0] : `(${keys.join(', ')})`
    const numeric = `typeof(${column}) IN ('integer', 'real')`
    return {
      unit: rule.unit,
      deleteSql: `DELETE FROM ${table} WHERE ${key} IN (SELECT ${keys.join(', ')} FROM ${table} WHERE ${column} <= ? AND ${numeric} ORDER BY ${column} LIMIT ${SWEEP_BATCH_ROWS})`,
      earliestSql: `SELECT ${column} AS expires FROM ${table} WHERE ${column} >= ? AND ${numeric} ORDER BY ${column} LIMIT 1`,
    }
  }
}
