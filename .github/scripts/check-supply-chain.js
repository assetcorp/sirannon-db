const { spawnSync } = require('node:child_process')
const { existsSync, lstatSync, readFileSync, readdirSync } = require('node:fs')
const { join } = require('node:path')

const WORKFLOW_DIR = '.github/workflows'
const MINIMUM_RELEASE_AGE_DAYS = 4
const MINIMUM_RELEASE_AGE_MINUTES = MINIMUM_RELEASE_AGE_DAYS * 24 * 60
const PACKAGE_SECTIONS = ['dependencies', 'devDependencies', 'optionalDependencies']
const OIDC_WORKFLOWS = new Set(['.github/workflows/publish.yml', '.github/workflows/publish-clients.yml'])
const ALLOWED_REMOTE_DEPENDENCIES = new Map([
  ['uWebSockets.js', 'github:uNetworking/uWebSockets.js#dddd8ffd1b2c28a66022160923ca92f064cdacb4'],
])
const ALLOWED_REMOTE_LOCKFILE_REFERENCES = [
  'https://codeload.github.com/uNetworking/uWebSockets.js/tar.gz/dddd8ffd1b2c28a66022160923ca92f064cdacb4',
]

const main = () => {
  const failures = [...checkWorkflows(), ...checkPackageManifests(), ...checkDependencyCooldowns(), ...checkLockfile()]

  if (failures.length === 0) {
    console.log('Supply-chain gate passed.')
    return
  }

  console.error(`Supply-chain gate failed with ${failures.length} issue(s).`)

  for (const failure of failures) {
    console.error(`- ${failure}`)
    console.error(`::error title=Supply-chain gate failed::${escapeAnnotationValue(failure)}`)
  }

  process.exitCode = 1
}

const checkWorkflows = () => {
  const failures = []

  for (const file of listFiles(WORKFLOW_DIR, /\.(ya?ml)$/)) {
    const content = readFileSync(file, 'utf8')

    if (hasPullRequestTargetTrigger(content)) {
      failures.push(`${file}: pull_request_target is not allowed for this repository`)
    }

    for (const action of findWorkflowActions(content)) {
      if (action.startsWith('./')) {
        continue
      }

      const ref = action.includes('@') ? action.slice(action.lastIndexOf('@') + 1) : ''

      if (!/^[a-f0-9]{40}$/i.test(ref)) {
        failures.push(`${file}: action '${action}' must be pinned to a full commit SHA`)
      }
    }

    if (!OIDC_WORKFLOWS.has(file) && /^\s*id-token:\s*write\s*$/m.test(content)) {
      failures.push(`${file}: id-token: write is only allowed in a workflow that publishes to npm or PyPI`)
    }
  }

  return failures
}

const checkPackageManifests = () => {
  const failures = []

  for (const file of listFiles('.', /(^|\/)package\.json$/)) {
    const manifest = JSON.parse(readFileSync(file, 'utf8'))

    for (const section of PACKAGE_SECTIONS) {
      for (const [name, specifier] of Object.entries(manifest[section] || {})) {
        if (specifier === 'latest') {
          failures.push(`${file}: ${section}.${name} must not use latest`)
        }

        if (/^(github:|git\+|https?:\/\/)/.test(specifier) && ALLOWED_REMOTE_DEPENDENCIES.get(name) !== specifier) {
          failures.push(`${file}: ${section}.${name} must not use an unapproved remote git or URL dependency`)
        }
      }
    }
  }

  return failures
}

const checkDependencyCooldowns = () => {
  const failures = []
  const workspace = readRequiredFile(
    'pnpm-workspace.yaml',
    failures,
    'pnpm-workspace.yaml is required for the supply-chain gate',
  )

  if (workspace) {
    const workspaceMatch = workspace.match(/^minimumReleaseAge:\s*(\d+)\s*$/m)
    const workspaceMinutes = workspaceMatch ? Number.parseInt(workspaceMatch[1], 10) : undefined

    if (!Number.isSafeInteger(workspaceMinutes) || workspaceMinutes < MINIMUM_RELEASE_AGE_MINUTES) {
      failures.push(`pnpm-workspace.yaml: minimumReleaseAge must be at least ${MINIMUM_RELEASE_AGE_MINUTES} minutes`)
    }

    failures.push(...checkMinimumReleaseAgeExcludes(workspace))
  }

  const dependabot = readRequiredFile(
    '.github/dependabot.yml',
    failures,
    '.github/dependabot.yml is required for the supply-chain gate',
  )

  if (!dependabot) {
    return failures
  }

  const updates = parseDependabotUpdates(dependabot)

  if (updates.length === 0) {
    failures.push('.github/dependabot.yml: at least one update entry is required')
  }

  for (const update of updates) {
    if (!Number.isSafeInteger(update.cooldownDays) || update.cooldownDays < MINIMUM_RELEASE_AGE_DAYS) {
      failures.push(
        `.github/dependabot.yml: update entry on line ${update.line} must use cooldown.default-days >= ${MINIMUM_RELEASE_AGE_DAYS}`,
      )
    }
  }

  return failures
}

const checkLockfile = () => {
  const failures = []
  const content = readRequiredFile('pnpm-lock.yaml', failures, 'pnpm-lock.yaml is required for the supply-chain gate')

  if (!content) {
    return failures
  }

  for (const match of content.matchAll(/https:\/\/codeload\.github\.com\/[^\s}:'"()]+/g)) {
    if (!ALLOWED_REMOTE_LOCKFILE_REFERENCES.includes(match[0])) {
      failures.push(`pnpm-lock.yaml contains unapproved remote tarball '${match[0]}'`)
    }
  }

  return failures
}

const readRequiredFile = (path, failures, message) => {
  if (!existsSync(path)) {
    failures.push(message)
    return undefined
  }

  return readFileSync(path, 'utf8')
}

const hasPullRequestTargetTrigger = content => {
  const lines = content.split(/\r?\n/)

  for (let index = 0; index < lines.length; index++) {
    const line = stripYamlComment(lines[index])
    const match = line.match(/^(['"]?)on\1:\s*(.*)$/)

    if (!match) {
      continue
    }

    const inlineValue = match[2].trim()

    if (inlineValue && /\bpull_request_target\b/.test(inlineValue)) {
      return true
    }

    for (let nestedIndex = index + 1; nestedIndex < lines.length; nestedIndex++) {
      const nestedLine = stripYamlComment(lines[nestedIndex])

      if (nestedLine.trim() === '') {
        continue
      }

      if (indentOf(nestedLine) === 0) {
        break
      }

      if (/\bpull_request_target\b/.test(nestedLine)) {
        return true
      }
    }
  }

  return false
}

const findWorkflowActions = content => {
  const actions = []

  for (const line of removeBlockScalars(content)) {
    const match = stripYamlComment(line).match(/^\s*(?:-\s*)?uses:\s*([^\s#]+).*$/)

    if (match) {
      actions.push(unquote(match[1]))
    }
  }

  return actions
}

const checkMinimumReleaseAgeExcludes = content => {
  const reader = `
import json, sys, yaml

document = yaml.compose(sys.stdin, Loader=yaml.CSafeLoader)
if not isinstance(document, yaml.MappingNode) or document.tag != 'tag:yaml.org,2002:map':
    sys.exit(1)
entries = []
seen = set()
for key, value in document.value:
    if key.tag != 'tag:yaml.org,2002:str' or '\${' in key.value or key.value in seen:
        sys.exit(1)
    seen.add(key.value)
    if key.value != 'minimumReleaseAgeExclude':
        if ''.join(c for c in key.value.lower() if c.isalnum()) == 'minimumreleaseageexclude':
            sys.exit(1)
        continue
    if value.tag == 'tag:yaml.org,2002:null' and value.value in ('', '~', 'null', 'Null', 'NULL'):
        continue
    if not isinstance(value, yaml.SequenceNode) or value.tag != 'tag:yaml.org,2002:seq':
        sys.exit(1)
    for item in value.value:
        if not isinstance(item, yaml.ScalarNode) or item.tag != 'tag:yaml.org,2002:str':
            sys.exit(1)
        entries.append(item.value)
print(json.dumps(entries))
`
  const { status, stdout, error } = spawnSync('/usr/bin/python3', ['-I', '-c', reader], {
    input: content,
    encoding: 'utf8',
  })
  if (error || status !== 0 || /[\u0085\u2028\u2029]/u.test(content)) {
    return ['pnpm-workspace.yaml: cannot read minimumReleaseAgeExclude as an unambiguous YAML list with system PyYAML']
  }
  const entries = JSON.parse(stdout)
  if (entries.every(isExactNpmRelease)) return []
  return [
    'pnpm-workspace.yaml: each minimumReleaseAgeExclude entry must contain one npm package and one exact x.y.z version',
  ]
}

const isExactNpmRelease = entry => {
  const separator = entry.lastIndexOf('@')
  const name = entry.slice(0, separator)
  const version = entry.slice(separator + 1)
  const packageName = /^(?:@[a-z0-9][a-z0-9._-]*\/[a-z0-9_-]|[a-z0-9])[a-z0-9._-]*$/i
  const numericVersion = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/
  return (
    separator > 0 &&
    name.length <= 214 &&
    name.toLowerCase() !== 'node_modules' &&
    name.toLowerCase() !== 'favicon.ico' &&
    packageName.test(name) &&
    numericVersion.test(version) &&
    version.split('.').every(part => Number.isSafeInteger(Number(part)))
  )
}

const parseDependabotUpdates = content => {
  const updates = []
  const lines = content.split(/\r?\n/)
  let inUpdates = false
  let current
  let cooldownIndent

  for (let index = 0; index < lines.length; index++) {
    const line = stripYamlComment(lines[index])

    if (line.trim() === '') {
      continue
    }

    const indent = indentOf(line)
    const trimmed = line.trim()

    if (indent === 0) {
      if (current) {
        updates.push(current)
        current = undefined
      }

      inUpdates = trimmed === 'updates:'
      cooldownIndent = undefined
      continue
    }

    if (!inUpdates) {
      continue
    }

    if (indent === 2 && trimmed.startsWith('- ')) {
      if (current) {
        updates.push(current)
      }

      current = { line: index + 1, cooldownDays: undefined }
      cooldownIndent = undefined
      continue
    }

    if (!current) {
      continue
    }

    if (trimmed === 'cooldown:') {
      cooldownIndent = indent
      continue
    }

    if (cooldownIndent !== undefined && indent > cooldownIndent) {
      const match = trimmed.match(/^default-days:\s*(\d+)\s*$/)

      if (match) {
        current.cooldownDays = Number.parseInt(match[1], 10)
      }
    }
  }

  if (current) {
    updates.push(current)
  }

  return updates
}

const removeBlockScalars = content => {
  const visibleLines = []
  let blockIndent

  for (const line of content.split(/\r?\n/)) {
    const indent = indentOf(line)

    if (blockIndent !== undefined) {
      if (line.trim() === '' || indent > blockIndent) {
        continue
      }

      blockIndent = undefined
    }

    visibleLines.push(line)

    if (/^\s*(?:-\s*)?[\w-]+:\s*[|>]/.test(stripYamlComment(line))) {
      blockIndent = indent
    }
  }

  return visibleLines
}

const listFiles = (directory, pattern) => {
  const files = []

  for (const entry of readdirSync(directory)) {
    const path = join(directory, entry)

    if (entry === 'node_modules' || entry === '.git') {
      continue
    }

    const stats = lstatSync(path)

    if (stats.isSymbolicLink()) {
      continue
    }

    if (stats.isDirectory()) {
      files.push(...listFiles(path, pattern))
      continue
    }

    if (pattern.test(path)) {
      files.push(path)
    }
  }

  return files.sort()
}

const stripYamlComment = line => line.replace(/\s+#.*$/, '')

const indentOf = line => line.match(/^\s*/)[0].length

const unquote = value => value.replace(/^['"]|['"]$/g, '')

const escapeAnnotationValue = value => value.replace(/%/g, '%25').replace(/\r/g, '%0D').replace(/\n/g, '%0A')

main()
