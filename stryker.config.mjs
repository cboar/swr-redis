import { mkdirSync } from 'node:fs'
import { dirname, resolve } from 'node:path'

// Stryker runs the command inside a sandbox copy, so the kill log needs an absolute path.
const killsLog = resolve(import.meta.dirname, 'reports/mutation/kills.jsonl')
// The reporter appends to it from each sandbox and fails if the folder is missing.
mkdirSync(dirname(killsLog), { recursive: true })

// --test-timeout turns async hangs into failures the kill log can attribute to a test.
const command = [
  `MUTATION_KILLS_LOG="${killsLog}"`,
  'node --test --test-concurrency=2 --test-timeout=2500',
  '--test-reporter=spec --test-reporter-destination=stdout',
  '--test-reporter=./scripts/mutation-reporter.mjs --test-reporter-destination=stdout',
  '"tests/*.test.ts"',
].join(' ')

/** @type {import('@stryker-mutator/api/core').PartialStrykerOptions} */
export default {
  testRunner: 'command',
  commandRunner: { command },
  mutate: ['src/**/*.ts', '!src/types.ts', '!src/index.ts'],
  checkers: ['typescript'],
  tsconfigFile: 'tsconfig.json',
  concurrency: 6,
  coverageAnalysis: 'off',
  reporters: ['html', 'json', 'clear-text', 'progress'],
  htmlReporter: { fileName: 'reports/mutation/index.html' },
  jsonReporter: { fileName: 'reports/mutation/mutation.json' },
  clearTextReporter: { allowColor: false, logTests: false },
  tempDirName: '.stryker-tmp',
  cleanTempDir: 'always',
}
