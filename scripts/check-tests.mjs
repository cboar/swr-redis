// Checks the unit tests for the conventions in AGENTS.md that a pattern can catch: paragraph-long
// test names, reassigned FakeRedis methods, real timers and files missing from tests/README.md.
import { readdirSync, readFileSync } from 'node:fs'

// AGENTS.md asks for under 80. The check only stops paragraph names, so a needed qualifier fits.
const MAX_NAME = 100
const checks = [
  {
    // A literal first argument to test(), possibly on the next line. Interpolations count as empty.
    pattern: /\btest\(\s*(['"`])((?:\\.|(?!\1)[^\\])*)\1/g,
    problem: ([, , name]) => {
      const length = name.replace(/\$\{[^}]*\}/g, '').length
      return length > MAX_NAME ? `test name is ${length} characters, over ${MAX_NAME}` : undefined
    },
  },
  {
    pattern: /\bredis\.\w+\s*=(?![=>])/g,
    problem: () => 'reassigns a FakeRedis method, use the faults in setup() instead',
  },
  {
    // Also catches `await setTimeout()` from node:timers/promises.
    pattern: /(?<![.\w])setTimeout\s*\(/g,
    problem: () => 'calls setTimeout, use mock timers and tick() instead',
  },
  {
    // Catches aliased sleeps such as `setTimeout as sleep`.
    pattern: /import\s*\{[^}]*\bsetTimeout\b[^}]*\}\s*from\s*['"](?:node:)?timers\/promises['"]/g,
    problem: () => 'imports setTimeout from timers/promises, use mock timers and tick() instead',
  },
]

const files = readdirSync('tests').filter((name) => name.endsWith('.test.ts'))
const listed = new Set(readFileSync('tests/README.md', 'utf8').match(/[\w-]+\.test\.ts/g))
const failures = [
  ...files
    .filter((file) => !listed.has(file))
    .map((file) => `tests/${file}: missing from tests/README.md`),
  ...[...listed]
    .filter((file) => !files.includes(file))
    .map((file) => `tests/README.md: lists missing ${file}`),
]
for (const file of files) {
  const source = readFileSync(`tests/${file}`, 'utf8')
  for (const { pattern, problem } of checks) {
    for (const match of source.matchAll(pattern)) {
      const message = problem(match)
      if (!message) continue
      const line = source.slice(0, match.index).split('\n').length
      failures.push(`tests/${file}:${line}: ${message}`)
    }
  }
}

if (failures.length > 0) {
  console.error(failures.join('\n'))
  process.exit(1)
}
console.log('Test conventions passed.')
