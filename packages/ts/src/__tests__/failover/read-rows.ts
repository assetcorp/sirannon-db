import { execFileSync } from 'node:child_process'

const READER = `
const { DatabaseSync } = require('node:sqlite')
const [path, sql] = process.argv.slice(1)
const file = new DatabaseSync(path, { readOnly: true, timeout: 5000 })
process.stdout.write(JSON.stringify(file.prepare(sql).all()))
file.close()
`

export function readRowsInSeparateProcess(path: string, sql: string): unknown[] {
  const output = execFileSync(process.execPath, ['--no-warnings', '-e', READER, path, sql], { encoding: 'utf8' })
  const rows: unknown = JSON.parse(output)
  if (!Array.isArray(rows)) throw new TypeError('The reader must print a JSON array')
  return rows
}
