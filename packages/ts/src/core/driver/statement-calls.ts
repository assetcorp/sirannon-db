import type { Counted, SQLiteStatement } from './types.js'

/**
 * Returns a statement whose every call that executes SQL passes through `around`, keeping each optional call that
 * `statement` has. The result carries no {@link SQLiteStatement.withTimeLimit}, so a caller that wraps a statement
 * with a time limit adds that call itself.
 *
 * @param statement - The statement to wrap.
 * @param around - Receives each call and returns its result, such as by mapping its errors.
 * @returns The wrapped statement.
 * @internal
 */
export function wrapStatementCalls(
  statement: SQLiteStatement,
  around: <T>(call: () => Promise<T>) => Promise<T>,
): SQLiteStatement {
  const { allRaw, allCounted, getCounted, allRawCounted, allWithColumns } = statement
  const result: SQLiteStatement = {
    all: <T>(...params: unknown[]) => around(() => statement.all<T>(...params)),
    get: <T>(...params: unknown[]) => around(() => statement.get<T>(...params)),
    run: (...params) => around(() => statement.run(...params)),
  }
  if (allRaw) {
    result.allRaw = <T>(...params: unknown[]) =>
      around(() => allRaw.call<SQLiteStatement, unknown[], Promise<T[]>>(statement, ...params))
  }
  if (allCounted) {
    result.allCounted = <T>(...params: unknown[]) =>
      around(() => allCounted.call<SQLiteStatement, unknown[], Promise<Counted<T[]>>>(statement, ...params))
  }
  if (getCounted) {
    result.getCounted = <T>(...params: unknown[]) =>
      around(() => getCounted.call<SQLiteStatement, unknown[], Promise<Counted<T | undefined>>>(statement, ...params))
  }
  if (allRawCounted) {
    result.allRawCounted = <T>(...params: unknown[]) =>
      around(() => allRawCounted.call<SQLiteStatement, unknown[], Promise<Counted<T[]>>>(statement, ...params))
  }
  if (allWithColumns) {
    result.allWithColumns = (limits, ...params) => around(() => allWithColumns.call(statement, limits, ...params))
  }
  return result
}
