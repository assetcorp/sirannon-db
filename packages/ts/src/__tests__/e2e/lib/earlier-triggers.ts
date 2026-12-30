import BetterSqlite3 from 'better-sqlite3'

const TEXT_CASE = /WHEN 'text' THEN ((?:NEW|OLD|"[^"]+")\."[^"]+") \|\| '' ELSE NULL END/g

export function captureTriggers(path: string): { name: string; sql: string }[] {
  const raw = new BetterSqlite3(path, { readonly: true, fileMustExist: true })
  try {
    return raw
      .prepare(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name GLOB '_sirannon_trg_*' ORDER BY name",
      )
      .all() as { name: string; sql: string }[]
  } finally {
    raw.close()
  }
}

export function storeEarlierTriggers(path: string): void {
  const triggers = captureTriggers(path)
  const raw = new BetterSqlite3(path, { fileMustExist: true })
  try {
    raw.pragma('busy_timeout = 5000')
    raw.transaction(() => {
      for (const { name, sql } of triggers) {
        raw.exec(`DROP TRIGGER "${name}"`)
        raw.exec(sql.replace(TEXT_CASE, (_, column) => `ELSE ${column} END`))
      }
    })()
  } finally {
    raw.close()
  }
  if (captureTriggers(path).some(({ sql }) => sql.includes("|| '' ELSE NULL END")))
    throw new Error('A trigger still records text')
}
