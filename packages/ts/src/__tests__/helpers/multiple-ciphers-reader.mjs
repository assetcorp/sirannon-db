import { readFileSync } from 'node:fs'
import { serialize } from 'node:v8'
import Database from 'better-sqlite3-multiple-ciphers'

const [path, sql] = process.argv.slice(2)
const key = readFileSync(0)
const db = new Database(path, { readonly: true })
try {
  db.pragma("cipher = 'aegis'")
  db.pragma("algorithm = 'aegis-256'")
  db.pragma(`key = "x'${key.toString('hex')}'"`)
  process.stdout.write(serialize(db.prepare(sql).all()))
} finally {
  db.close()
}
