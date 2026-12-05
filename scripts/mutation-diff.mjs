// Compares a Stryker report's surviving mutants with scripts/mutation-baseline.json.
// Mutants are keyed by file, mutator, source line text, and replacement rather than line numbers,
// so edits elsewhere in a file don't break the comparison.
//
//   node scripts/mutation-diff.mjs                        fails on mutants that newly survive
//   node scripts/mutation-diff.mjs --update               rewrites the baseline survivors
//   node scripts/mutation-diff.mjs --report <path>        reads another report
//   node scripts/mutation-diff.mjs --against <path>       compares with another report's survivors
import { readFileSync, writeFileSync } from 'node:fs'

const BASELINE = 'scripts/mutation-baseline.json'
const UNDETECTED = new Set(['Survived', 'NoCoverage'])

const args = process.argv.slice(2)
const option = (name) => {
  const i = args.indexOf(name)
  return i === -1 ? undefined : args[i + 1]
}

const current = readReport(option('--report') ?? 'reports/mutation/mutation.json')
const baseline = JSON.parse(readFileSync(BASELINE, 'utf8'))
const flaky = new Set(baseline.flaky)

if (args.includes('--update')) {
  const survivors = [...current.survivors].sort()
  writeFileSync(BASELINE, JSON.stringify({ ...baseline, survivors }, null, 2) + '\n')
  console.log(`Wrote ${survivors.length} survivors to ${BASELINE} (score ${current.score})`)
  process.exit(0)
}

const against = option('--against')
const expected = against ? readReport(against).survivors : new Set(baseline.survivors)

const newSurvivors = [...current.survivors].filter((k) => !expected.has(k))
const regressions = newSurvivors.filter((k) => !flaky.has(k))
const nowKilled = [...expected].filter((k) => !current.survivors.has(k) && !flaky.has(k))

console.log(`Score ${current.score}, ${current.survivors.size} survivors`)
section('Newly surviving', regressions)
section(
  'Newly surviving, known flaky (ignored)',
  newSurvivors.filter((k) => flaky.has(k)),
)
const statusOf = (k) => current.status.get(k)
section(
  'Now detected',
  nowKilled.filter((k) => statusOf(k) === 'Killed' || statusOf(k) === 'Timeout'),
)
section(
  'Now excluded (type error or ignored)',
  nowKilled.filter((k) => statusOf(k) && statusOf(k) !== 'Killed' && statusOf(k) !== 'Timeout'),
)
section(
  'No longer generated (source changed)',
  nowKilled.filter((k) => !statusOf(k)),
)
process.exitCode = regressions.length > 0 ? 1 : 0

function section(title, keys) {
  if (keys.length === 0) return
  console.log(`\n${title} (${keys.length}):`)
  for (const key of keys.sort()) console.log(`  ${key}`)
}

function readReport(path) {
  const report = JSON.parse(readFileSync(path, 'utf8'))
  const status = new Map()
  const survivors = new Set()
  let detected = 0
  let undetected = 0
  for (const [file, { source, mutants }] of Object.entries(report.files)) {
    const lines = source.split('\n')
    const seen = new Map()
    const ordered = [...mutants].sort(
      (a, b) =>
        a.location.start.line - b.location.start.line ||
        a.location.start.column - b.location.start.column,
    )
    for (const m of ordered) {
      const text = flat(lines[m.location.start.line - 1])
      const base = `${file} | ${m.mutatorName} | ${text} => ${flat(m.replacement)}`
      const n = (seen.get(base) ?? 0) + 1
      seen.set(base, n)
      const key = n === 1 ? base : `${base} #${n}`
      status.set(key, m.status)
      if (UNDETECTED.has(m.status)) {
        survivors.add(key)
        undetected++
      } else if (m.status === 'Killed' || m.status === 'Timeout') detected++
    }
  }
  const score = `${((100 * detected) / (detected + undetected)).toFixed(2)}%`
  return { status, survivors, score }
}

function flat(text) {
  return String(text).trim().replace(/\s+/g, ' ')
}
