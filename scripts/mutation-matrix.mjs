// Kill matrix analysis for a Stryker run that used scripts/mutation-reporter.mjs.
//
//   node scripts/mutation-matrix.mjs                 summary: files, top contributors, attribution
//   node scripts/mutation-matrix.mjs --zero          also list every test with no unique kills
//   node scripts/mutation-matrix.mjs --test <text>   mutants killed by tests whose name contains text
//   node scripts/mutation-matrix.mjs --groups        tests grouped by the src function they pin down
import { readFileSync } from 'node:fs'
import ts from 'typescript'

const REPORT = 'reports/mutation/mutation.json'
const KILLS = 'reports/mutation/kills.jsonl'
const DETECTED = new Set(['Killed', 'Timeout'])

const args = process.argv.slice(2)
const flag = (name) => args.includes(name)
const option = (name) => {
  const i = args.indexOf(name)
  return i === -1 ? undefined : args[i + 1]
}

const report = JSON.parse(readFileSync(REPORT, 'utf8'))
const mutants = new Map()
for (const [file, { source, mutants: list }] of Object.entries(report.files)) {
  const lines = source.split('\n')
  const regionAt = regionsOf(file, source)
  for (const m of list) {
    if (!DETECTED.has(m.status)) continue
    const { line, column } = m.location.start
    mutants.set(m.id, {
      ...m,
      file,
      line,
      text: lines[line - 1].trim(),
      region: regionAt(line, column),
      killers: new Set(),
    })
  }
}

const tests = new Map()
for (const row of readFileSync(KILLS, 'utf8').split('\n')) {
  if (!row) continue
  const { mutant, file, test } = JSON.parse(row)
  const m = mutants.get(mutant)
  if (!m) continue
  const key = `${file} > ${test}`
  if (!tests.has(key)) tests.set(key, { key, file, test, kills: new Set() })
  tests.get(key).kills.add(m)
  m.killers.add(key)
}

for (const t of tests.values()) {
  t.unique = [...t.kills].filter((m) => m.killers.size === 1).length
}

const query = option('--test')
if (query !== undefined) listKills(query)
else if (flag('--groups')) printGroups()
else printSummary()

function printSummary() {
  const detected = [...mutants.values()]
  const unattributed = detected.filter((m) => m.killers.size === 0)
  const count = (list, status) => list.filter((m) => m.status === status).length
  console.log(
    `Detected mutants: ${detected.length} (${count(detected, 'Killed')} killed, ${count(detected, 'Timeout')} timeout)`,
  )
  console.log(
    `Without a test attribution: ${unattributed.length} (${count(unattributed, 'Killed')} killed, ${count(unattributed, 'Timeout')} timeout)`,
  )
  console.log(`Tests with at least one kill: ${tests.size}\n`)

  const files = new Map()
  for (const t of tests.values()) {
    const f = files.get(t.file) ?? { tests: 0, zero: 0, kills: new Set() }
    f.tests++
    if (t.unique === 0) f.zero++
    for (const m of t.kills) f.kills.add(m)
    files.set(t.file, f)
  }
  const fileRows = [...files].map(([file, f]) => {
    const unique = [...f.kills].filter((m) =>
      [...m.killers].every((k) => tests.get(k).file === file),
    ).length
    return [file, f.tests, f.zero, f.kills.size, unique]
  })
  fileRows.sort((a, b) => b[4] - a[4])
  table(['test file', 'tests', 'zero-unique tests', 'kills', 'unique kills'], fileRows)

  const ranked = [...tests.values()].sort((a, b) => b.unique - a.unique)
  console.log('\nLargest unique-kill contributors:')
  table(
    ['unique', 'kills', 'test'],
    ranked.slice(0, 15).map((t) => [t.unique, t.kills.size, label(t)]),
  )

  const zero = ranked.filter((t) => t.unique === 0)
  console.log(`\nTests with no unique kills: ${zero.length} of ${tests.size}`)
  if (flag('--zero')) for (const t of zero) console.log(`  ${t.kills.size}\t${label(t)}`)
}

function listKills(text) {
  const matched = [...tests.values()].filter((t) => t.test.includes(text))
  if (matched.length === 0) console.log(`No test name contains "${text}"`)
  for (const t of matched) {
    console.log(`${label(t, Infinity)}\n  ${t.kills.size} kills, ${t.unique} unique`)
    const sorted = [...t.kills].sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line)
    for (const m of sorted) {
      const mark = m.killers.size === 1 ? '*' : ' '
      console.log(
        `  ${mark} ${m.file}:${m.line} ${m.mutatorName} | ${clip(m.text, 70)} => ${clip(m.replacement, 40)}`,
      )
    }
  }
}

// Each test goes to the src region holding most of its kills, weighting a mutant by 1/killers so
// mutants that only this test catches dominate over ones the whole suite catches.
function printGroups() {
  const groups = new Map()
  for (const t of tests.values()) {
    const weights = new Map()
    for (const m of t.kills)
      weights.set(m.region, (weights.get(m.region) ?? 0) + 1 / m.killers.size)
    const [region] = [...weights].sort((a, b) => b[1] - a[1])[0]
    if (!groups.has(region)) groups.set(region, [])
    groups.get(region).push(t)
  }
  const sorted = [...groups].sort((a, b) => b[1].length - a[1].length)
  for (const [region, members] of sorted) {
    const files = [...new Set(members.map((t) => t.file.replace(/^tests\//, '')))]
    console.log(`${region}: ${members.length} tests from ${files.join(', ')}`)
    for (const t of members) console.log(`    ${t.unique}/${t.kills.size}  ${label(t, 110)}`)
  }
}

// Maps a position to the innermost named function, method, or top-level constant around it.
function regionsOf(file, source) {
  const sf = ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true)
  const spans = []
  const visit = (node, owner) => {
    const name = nameOf(node, owner)
    if (name) spans.push({ start: node.getStart(sf), end: node.getEnd(), name })
    ts.forEachChild(node, (child) => visit(child, ts.isClassDeclaration(node) ? node : owner))
  }
  visit(sf, undefined)
  const short = file.replace(/^src\//, '').replace(/\.ts$/, '')
  return (line, column) => {
    const pos = sf.getPositionOfLineAndCharacter(line - 1, column - 1)
    let best
    for (const s of spans) {
      if (s.start <= pos && pos < s.end && (!best || s.end - s.start < best.end - best.start)) {
        best = s
      }
    }
    return `${short}:${best ? best.name : '(module)'}`
  }
}

function nameOf(node, owner) {
  const id = (n) => (n && (ts.isIdentifier(n) || ts.isPrivateIdentifier(n)) ? n.text : undefined)
  const inClass = (name) => (owner?.name ? `${owner.name.text}.${name}` : name)
  if (ts.isFunctionDeclaration(node)) return id(node.name)
  if (ts.isMethodDeclaration(node) || ts.isGetAccessor(node)) return inClass(id(node.name))
  if (ts.isConstructorDeclaration(node)) return inClass('constructor')
  if (ts.isVariableStatement(node) && node.parent && ts.isSourceFile(node.parent)) {
    return id(node.declarationList.declarations[0]?.name)
  }
  return undefined
}

function label(t, width = 100) {
  return clip(`${t.file.replace(/^tests\//, '')} > ${t.test}`, width)
}

function clip(text, width) {
  const flat = String(text).replace(/\s+/g, ' ')
  return flat.length > width ? flat.slice(0, width - 1) + '…' : flat
}

function table(headers, rows) {
  const widths = headers.map((h, i) => Math.max(h.length, ...rows.map((r) => String(r[i]).length)))
  const line = (cells) => cells.map((c, i) => String(c).padEnd(widths[i])).join('  ')
  console.log(line(headers))
  for (const r of rows) console.log(line(r))
}
