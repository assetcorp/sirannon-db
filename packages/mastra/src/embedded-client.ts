import type { Database, Transaction } from '@delali/sirannon-db'
import type {
  SqliteClient,
  SqliteResultSet,
  SqliteStatement,
  SqliteTransaction,
  SqliteTransactionMode,
} from '@mastra/libsql'
import { statementShape } from './statement-shape.js'
import {
  changesResult,
  emptyResult,
  type PlainStatement,
  plainStatement,
  returningResult,
  rowsResult,
} from './values.js'

const EMBEDDED_PROTOCOL = 'file'

class RequestedRollback extends Error {
  constructor() {
    super('The caller rolled the transaction back')
    this.name = 'RequestedRollback'
  }
}

function closedClientError(): Error {
  return new Error('This Sirannon storage client is closed, so it executes no further statements')
}

function closedTransactionError(): Error {
  return new Error('This transaction has already committed or rolled back, so it executes no further statements')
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
  private finished = false

  constructor(
    private readonly tx: Transaction,
    private readonly finish: (commit: boolean) => Promise<void>,
  ) {}

  get closed(): boolean {
    return this.finished
  }

  async execute(statement: string | SqliteStatement): Promise<SqliteResultSet> {
    if (this.finished) throw closedTransactionError()
    return runInTransaction(this.tx, plainStatement(statement))
  }

  async commit(): Promise<void> {
    if (this.finished) throw closedTransactionError()
    this.finished = true
    await this.finish(true)
  }

  async rollback(): Promise<void> {
    if (this.finished) return
    this.finished = true
    await this.finish(false)
  }

  close(): void {
    if (this.finished) return
    this.finished = true
    this.finish(false).catch(() => {})
  }
}

function openTransaction(database: Database): Promise<SqliteTransaction> {
  return new Promise<SqliteTransaction>((resolveOpen, rejectOpen) => {
    const rollback = new RequestedRollback()
    let opened = false
    let decide: (commit: boolean) => void = () => {}
    const decision = new Promise<boolean>(resolve => {
      decide = resolve
    })
    const settled = database
      .transaction(async tx => {
        opened = true
        resolveOpen(new EmbeddedTransaction(tx, finish))
        if (!(await decision)) throw rollback
      })
      .catch((err: unknown) => {
        if (err !== rollback) throw err
      })
    settled.catch((err: unknown) => {
      if (!opened) rejectOpen(err)
    })
    function finish(commit: boolean): Promise<void> {
      decide(commit)
      return settled
    }
  })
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
    return openTransaction(this.database)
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
