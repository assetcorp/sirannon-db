import type { Database, Transaction } from '@delali/sirannon-db'
import type {
  SqliteClient,
  SqliteResultSet,
  SqliteStatement,
  SqliteTransaction,
  SqliteTransactionMode,
} from '@mastra/libsql'
import { statementShape } from './statement-shape.js'
import { savepointCommand, TransactionSession } from './transaction-session.js'
import {
  changesResult,
  emptyResult,
  type PlainStatement,
  plainStatement,
  returningResult,
  rowsResult,
} from './values.js'

const EMBEDDED_PROTOCOL = 'file'

function closedClientError(): Error {
  return new Error('This Sirannon storage client is closed, so it executes no further statements')
}

async function runInTransaction(tx: Transaction, statement: PlainStatement): Promise<SqliteResultSet> {
  const shape = statementShape(statement.sql)
  if (shape.connectionTuning) return emptyResult()
  if (shape.returnsRows) {
    const rows = await tx.query<Record<string, unknown>>(statement.sql, statement.params)
    return shape.writes ? returningResult(rows) : rowsResult(rows)
  }
  const result = await tx.execute(statement.sql, statement.params)
  return changesResult(result.changes, result.lastInsertRowId)
}

class EmbeddedTransaction implements SqliteTransaction {
  constructor(private readonly session: TransactionSession) {}

  get closed(): boolean {
    return this.session.closed
  }

  async execute(statement: string | SqliteStatement): Promise<SqliteResultSet> {
    const plain = plainStatement(statement)
    const savepoint = savepointCommand(plain.sql)
    if (savepoint === undefined) return this.session.run(tx => runInTransaction(tx, plain))
    await this.session.savepoint(savepoint)
    return emptyResult()
  }

  commit(): Promise<void> {
    return this.session.end(true)
  }

  rollback(): Promise<void> {
    return this.session.end(false)
  }

  close(): void {
    this.session.end(false).catch(() => {})
  }
}

class EmbeddedSqliteClient implements SqliteClient {
  readonly protocol = EMBEDDED_PROTOCOL
  private isClosed = false

  constructor(private readonly database: Database) {}

  get closed(): boolean {
    return this.isClosed
  }

  async execute(statement: string | SqliteStatement): Promise<SqliteResultSet> {
    this.assertOpen()
    const plain = plainStatement(statement)
    const shape = statementShape(plain.sql)
    if (shape.connectionTuning) return emptyResult()
    if (shape.returnsRows && !shape.writes) {
      return rowsResult(await this.database.query<Record<string, unknown>>(plain.sql, plain.params))
    }
    if (shape.returnsRows) {
      return this.database.transaction(tx => runInTransaction(tx, plain))
    }
    const result = await this.database.execute(plain.sql, plain.params)
    return changesResult(result.changes, result.lastInsertRowId)
  }

  async batch(statements: Array<string | SqliteStatement>, _mode?: SqliteTransactionMode): Promise<SqliteResultSet[]> {
    this.assertOpen()
    const plain = statements.map(plainStatement)
    if (plain.length === 0) return []
    return this.database.transaction(async tx => {
      const results: SqliteResultSet[] = []
      for (const statement of plain) results.push(await runInTransaction(tx, statement))
      return results
    })
  }

  async transaction(_mode?: SqliteTransactionMode): Promise<SqliteTransaction> {
    this.assertOpen()
    return new EmbeddedTransaction(await TransactionSession.open(this.database))
  }

  close(): void {
    this.isClosed = true
  }

  private assertOpen(): void {
    if (this.isClosed) throw closedClientError()
  }
}

export function embeddedSqliteClient(database: Database): SqliteClient {
  return new EmbeddedSqliteClient(database)
}
