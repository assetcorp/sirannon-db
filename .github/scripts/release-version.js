const semver = require('semver')
const { version: current } = require('../../packages/ts/package.json')
const { SUITES } = require('./release-suites.js')

const { RELEASE_VERSION: input, DIST_TAG: tag, REPUBLISH: republish } = process.env
if (!['true', 'false'].includes(republish)) throw new Error('Set republish to true or false.')
const retry = republish === 'true'
const increment = ['major', 'minor', 'patch'].includes(input)
const version = retry ? current : increment ? semver.inc(current, input) : input
if (!version || semver.valid(version) !== version || (!retry && !semver.gt(version, current))) {
  throw new Error(`Choose a version above ${current}, or select republish to stage the committed version.`)
}
const expected = semver.prerelease(version) === null ? 'latest' : 'next'
if (tag !== expected || (retry && tag !== 'latest')) {
  throw new Error('Use latest for a stable release or next with an exact prerelease version.')
}
const maxFilenameBytes = 255
for (const family of ['sqlite', 'vfs']) {
  for (const { artifact } of SUITES[`${family}-platform`].targets) {
    const filename = `delali-${artifact.replace(/-musl$/, '')}-${version}.tgz`
    if (Buffer.byteLength(filename) > maxFilenameBytes) {
      throw new Error(`Choose a shorter version. Every package filename must fit in ${maxFilenameBytes} bytes.`)
    }
  }
}
console.log(`version=${version}`)
