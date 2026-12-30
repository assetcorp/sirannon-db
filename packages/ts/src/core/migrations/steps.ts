import type { SQLiteConnection } from '../driver/types.js'
import type { ExecutionDeadline } from '../execution-deadline.js'
import { EXPIRY_RULES_TABLE } from '../internal-tables.js'
import { executeMigrationScript, MigrationExpiryRules } from '../row-expiry/expiry-rules.js'
import type { AppliedMigrationRow } from '../system-catalog/migrations-table.js'
import { selectTableExists } from '../system-catalog/sqlite-catalog.js'
import { Transaction } from '../transaction.js'
import type { Migration } from './types.js'

export interface MigrationSteps {
  rowExpiry?: boolean
  validate?(sql: string): void
  execute?(conn: SQLiteConnection, step: Migration['up']): Promise<void>
  recorded?(conn: SQLiteConnection, row: AppliedMigrationRow, direction: 'up' | 'down'): Promise<void>
  checksumFilled?(conn: SQLiteConnection, row: AppliedMigrationRow): Promise<void>
}

export async function executeMigrationStep(
  conn: SQLiteConnection,
  step: Migration['up'],
  deadline: ExecutionDeadline | null,
  steps: MigrationSteps,
): Promise<void> {
  if (steps.execute) return steps.execute(conn, step)
  if (typeof step === 'string') return executeMigrationScript(conn, step, steps.rowExpiry === true)
  const rules = (await selectTableExists(conn, EXPIRY_RULES_TABLE)) ? await MigrationExpiryRules.read(conn) : null
  const tx = new Transaction(conn).withDeadline(deadline).withMigrationRules(rules)
  try {
    await step(tx)
    await rules?.settle()
  } finally {
    tx.end()
  }
}
