export type SqlToken =
  | { readonly kind: 'word'; readonly text: string; readonly depth: number }
  | { readonly kind: 'parameter'; readonly text: string; readonly start: number; readonly end: number }
  | { readonly kind: 'symbol'; readonly text: string; readonly depth: number }

const QUESTION_MARK = 63
const COLON = 58
const AT_SIGN = 64
const DOLLAR = 36

function isDigit(code: number): boolean {
  return code >= 48 && code <= 57
}

function isWordStart(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95 || code > 127
}

function isWordPart(code: number): boolean {
  return isWordStart(code) || isDigit(code) || code === DOLLAR
}

function closingIndex(sql: string, start: number, close: string): number {
  let index = start + 1
  while (index < sql.length) {
    if (sql[index] === close) {
      if (close !== ']' && sql[index + 1] === close) {
        index += 2
        continue
      }
      return index
    }
    index++
  }
  return sql.length
}

function parameterEnd(sql: string, start: number): number {
  const code = sql.charCodeAt(start)
  let end = start + 1
  if (code === QUESTION_MARK) {
    while (end < sql.length && isDigit(sql.charCodeAt(end))) end++
    return end
  }
  if (end >= sql.length || !isWordPart(sql.charCodeAt(end))) return start
  while (end < sql.length && isWordPart(sql.charCodeAt(end))) end++
  return end
}

export function scanSql(sql: string, visit: (token: SqlToken) => boolean | undefined): void {
  let depth = 0
  let index = 0
  while (index < sql.length) {
    const char = sql[index]
    const code = sql.charCodeAt(index)
    if (char === '-' && sql[index + 1] === '-') {
      const end = sql.indexOf('\n', index)
      index = end === -1 ? sql.length : end + 1
      continue
    }
    if (char === '/' && sql[index + 1] === '*') {
      const end = sql.indexOf('*/', index + 2)
      index = end === -1 ? sql.length : end + 2
      continue
    }
    if (char === "'" || char === '"' || char === '`') {
      index = closingIndex(sql, index, char) + 1
      continue
    }
    if (char === '[') {
      index = closingIndex(sql, index, ']') + 1
      continue
    }
    if (code === QUESTION_MARK || code === COLON || code === AT_SIGN || code === DOLLAR) {
      const end = parameterEnd(sql, index)
      if (end > index) {
        if (visit({ kind: 'parameter', text: sql.slice(index, end), start: index, end })) return
        index = end
        continue
      }
    }
    if (isWordStart(code)) {
      let end = index + 1
      while (end < sql.length && isWordPart(sql.charCodeAt(end))) end++
      if (visit({ kind: 'word', text: sql.slice(index, end).toLowerCase(), depth })) return
      index = end
      continue
    }
    if (char === '(') depth++
    if (char === ')') depth = Math.max(0, depth - 1)
    if (visit({ kind: 'symbol', text: char ?? '', depth })) return
    index++
  }
}
