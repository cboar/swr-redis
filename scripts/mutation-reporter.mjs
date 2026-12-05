import { appendFileSync } from 'node:fs'
import { relative } from 'node:path'

// node:test reporter for Stryker's command runner. For each failing test under an active mutant,
// appends {mutant, file, test, type} to MUTATION_KILLS_LOG. Prints nothing itself.
const mutant = process.env.__STRYKER_ACTIVE_MUTANT__
const log = process.env.MUTATION_KILLS_LOG

export default async function* mutationReporter(source) {
  for await (const event of source) {
    if (!mutant || !log || event.type !== 'test:fail') continue
    const { name, file, details } = event.data
    const type = details?.error?.failureType
    // A suite fails whenever a child does; the child already has its own line.
    if (type === 'subtestsFailed') continue
    const line = { mutant, file: file && relative(process.cwd(), file), test: name, type }
    // One small append per line, so concurrent sandboxes don't interleave records.
    appendFileSync(log, JSON.stringify(line) + '\n')
  }
}
