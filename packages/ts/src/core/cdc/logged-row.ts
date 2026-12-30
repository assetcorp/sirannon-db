import { CDCError } from '../errors.js'
import { decodeTaggedValues, isTaggedValue, setOwnValue } from './encoding.js'

/** The table and the sequence of a change, as the change log stores them. @internal */
export interface LoggedPosition {
  table_name: string
  seq: number | bigint | string
}

/**
 * Thrown when a change in the log holds a row that no JSON parser can read.
 *
 * @internal
 */
export class UnreadableChangeError extends CDCError {
  /** The sequence of the change. */
  readonly seq: bigint

  constructor({ table_name, seq }: LoggedPosition) {
    super(
      `Change ${seq} in the change log holds a row of table '${table_name}' that is not a JSON object. Read the table to find its current rows`,
    )
    this.name = 'UnreadableChangeError'
    this.seq = BigInt(seq)
  }
}

/**
 * Decodes one row of the change log. An earlier version of Sirannon records the TEXT that a SQLite JSON function returns
 * as JSON, so the function returns the text of each array, each boolean, and each object that is not a valid envelope.
 *
 * @param json - The row, as the change log stores it.
 * @param position - The table and the sequence of the change.
 * @param textColumns - The columns with TEXT affinity, in which a number is the text of its digits.
 * @returns The value of each column.
 * @throws {@link UnreadableChangeError} when `json` is not a JSON object.
 * @internal
 */
export function decodeLoggedRow(
  json: string,
  position: LoggedPosition,
  textColumns?: ReadonlySet<string>,
): Record<string, unknown> {
  const parsed = parseObject(json)
  if (parsed === null) throw new UnreadableChangeError(position)
  const row: Record<string, unknown> = {}
  let texts: Map<string, string> | undefined
  for (const [column, value] of Object.entries(parsed)) {
    if (!isJsonText(value, textColumns?.has(column) === true)) {
      setOwnValue(row, column, decodeTaggedValues(value))
      continue
    }
    texts ??= memberTexts(json)
    setOwnValue(row, column, texts.get(column))
  }
  return row
}

function parseObject(json: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = JSON.parse(json)
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) return null
    return parsed as Record<string, unknown>
  } catch {
    return null
  }
}

function isJsonText(value: unknown, inTextColumn: boolean): boolean {
  if (typeof value === 'number') return inTextColumn
  if (typeof value === 'boolean') return true
  return value !== null && typeof value === 'object' && !isTaggedValue(value)
}

function memberTexts(json: string): Map<string, string> {
  const texts = new Map<string, string>()
  let at = json.indexOf('"')
  while (at !== -1) {
    const keyEnd = stringEnd(json, at)
    const start = json.indexOf(':', keyEnd) + 1
    const end = memberEnd(json, start)
    texts.set(JSON.parse(json.slice(at, keyEnd)), json.slice(start, end).trim())
    at = json.indexOf('"', end)
  }
  return texts
}

function stringEnd(json: string, start: number): number {
  let at = start + 1
  while (json[at] !== '"') at += json[at] === '\\' ? 2 : 1
  return at + 1
}

function memberEnd(json: string, start: number): number {
  let depth = 0
  let at = start
  while (at < json.length) {
    const char = json[at]
    if (char === '"') {
      at = stringEnd(json, at)
      continue
    }
    if (depth === 0 && (char === ',' || char === '}')) return at
    if (char === '{' || char === '[') depth++
    if (char === '}' || char === ']') depth--
    at++
  }
  return at
}
