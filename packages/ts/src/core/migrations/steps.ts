import type { SQLiteConnection } from '../driver/types.js'
import type { ExecutionDeadline } from '../execution-deadline.js'
import { Transaction } from '../transaction.js'
import type { Migration } from './types.js'

/** Executes migration statements and records their history in the same transaction. @internal */
export interface MigrationSteps {
  validate?(sql: string): void
  execute?(conn: SQLiteConnection, step: Migration['up']): Promise<void>
  recorded?(conn: SQLiteConnection, migration: Migration, direction: 'up' | 'down'): Promise<void>
}

/** Executes the SQL or callback for one migration inside the caller's transaction.
 * @param conn - The writer inside the transaction.
 * @param step - The SQL or application callback.
 * @param deadline - The time limit of the writer hold.
 * @param steps - The database's replication hooks.
 * @internal
 */
export async function executeMigrationStep(
  conn: SQLiteConnection,
  step: Migration['up'],
  deadline: ExecutionDeadline | null,
  steps: MigrationSteps,
): Promise<void> {
  if (steps.execute) return steps.execute(conn, step)
  if (typeof step === 'string') return conn.exec(step)
  const tx = new Transaction(conn).withDeadline(deadline)
  try {
    await step(tx)
  } finally {
    tx.end()
  }
}
