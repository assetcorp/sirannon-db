const { execFileSync } = require('node:child_process')
const { version } = require('../../packages/ts/package.json')

const git = (...args) => execFileSync('git', args, { encoding: 'utf8' }).trim()
const { GITHUB_REF: ref, GITHUB_SHA: commit, REPUBLISH: republish, DRY_RUN: preview } = process.env
if (republish === 'true') {
  const tag = `refs/tags/v${version}`
  if (ref !== tag && ref !== 'refs/heads/main') throw new Error(`Select ${tag} to recover this release.`)
  git('fetch', '--quiet', '--no-tags', 'origin', tag)
  if (git('rev-parse', 'FETCH_HEAD^{commit}') !== commit) {
    throw new Error(`Select ${tag} so that the retry stages the tagged source.`)
  }
  git('fetch', '--quiet', '--no-tags', 'origin', 'main')
  git('merge-base', '--is-ancestor', commit, 'FETCH_HEAD')
  const current = JSON.parse(git('show', 'FETCH_HEAD:packages/ts/package.json')).version
  if (version !== current) throw new Error(`The stable version on main is ${current}.`)
} else if (preview !== 'true') {
  if (ref !== 'refs/heads/main') throw new Error('Dispatch a new release from main.')
  git('fetch', '--quiet', '--no-tags', 'origin', 'main')
  if (git('rev-parse', 'FETCH_HEAD') !== commit) throw new Error('Dispatch the release from the current tip of main.')
}
