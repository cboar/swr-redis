import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import {
  copyFileSync,
  mkdtempSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const root = dirname(dirname(fileURLToPath(import.meta.url)))
const temporary = mkdtempSync(join(tmpdir(), 'swr-package-'))

const peerTargets = [
  { ioredis: 'ioredis-v5', ioredisMajor: 5, bson: 'bson-v6', bsonMajor: 6 },
  { ioredis: 'ioredis', ioredisMajor: 6, bson: 'bson', bsonMajor: 7 },
]

function installPackage(tarballPath, runDir, dependencies) {
  const installed = join(runDir, 'node_modules', 'swr-redis')
  mkdirSync(installed, { recursive: true })
  execFileSync('tar', ['-xzf', tarballPath, '--strip-components=1', '-C', installed])
  for (const [dependency, source] of dependencies) {
    symlinkSync(
      join(root, 'node_modules', source),
      join(runDir, 'node_modules', dependency),
      'junction',
    )
  }
  writeFileSync(join(runDir, 'package.json'), JSON.stringify({ type: 'module' }))
  return installed
}

function runConsumer(runDir, file) {
  copyFileSync(join(root, 'tests/package', file), join(runDir, file))
  execFileSync(process.execPath, [file, pathToFileURL(join(root, 'tests/fake-redis.ts')).href], {
    cwd: runDir,
    stdio: 'inherit',
  })
}

function installedVersion(runDir, name, major) {
  const { version } = JSON.parse(
    readFileSync(join(runDir, 'node_modules', name, 'package.json'), 'utf8'),
  )
  assert.equal(Number(version.split('.')[0]), major, `Expected ${name} ${major}.x, got ${version}`)
  return version
}

try {
  // Exercise prepack as well as the actual tarball, outside the source checkout.
  execFileSync('npm', ['pack', '--pack-destination', temporary], { cwd: root, stdio: 'pipe' })
  const tarball = readdirSync(temporary).find((name) => name.endsWith('.tgz'))
  assert.ok(tarball)
  const tarballPath = join(temporary, tarball)
  const testedVersions = []

  for (const target of peerTargets) {
    const runDir = join(temporary, `consumer-${target.ioredis}`)
    const installed = installPackage(tarballPath, runDir, [
      ['bson', target.bson],
      ['ioredis', target.ioredis],
      ['msgpackr', 'msgpackr'],
      ['@types', '@types'],
    ])
    const ioredisVersion = installedVersion(runDir, 'ioredis', target.ioredisMajor)
    const bsonVersion = installedVersion(runDir, 'bson', target.bsonMajor)
    testedVersions.push(`ioredis ${ioredisVersion} + bson ${bsonVersion}`)

    const manifest = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'))
    assert.equal(manifest.name, 'swr-redis')
    assert.equal(manifest.main, './dist/index.js')
    assert.equal(manifest.types, './dist/index.d.ts')
    assert.equal(manifest.peerDependencies?.ioredis, '^5.11.1 || ^6.0.0')
    assert.equal(manifest.peerDependenciesMeta?.msgpackr?.optional, true)
    assert.equal(manifest.sideEffects, false)
    for (const entry of Object.values(manifest.exports)) {
      const mapPath = join(installed, `${entry.types}.map`)
      const map = JSON.parse(readFileSync(mapPath, 'utf8'))
      assert.deepEqual(
        map.sources.map((source) => join(dirname(mapPath), source)),
        [join(installed, entry.source)],
      )
    }
    for (const file of readdirSync(join(installed, 'dist'), { recursive: true })) {
      if (!file.endsWith('.map')) continue
      const mapPath = join(installed, 'dist', file)
      const map = JSON.parse(readFileSync(mapPath, 'utf8'))
      for (const source of map.sources) {
        assert.ok(readFileSync(join(dirname(mapPath), source), 'utf8'))
      }
    }

    runConsumer(runDir, 'consumer.mjs')
    copyFileSync(join(root, 'tests/package/consumer.ts'), join(runDir, 'consumer.ts'))
    for (const [moduleKind, resolution] of [
      ['nodenext', 'nodenext'],
      ['esnext', 'bundler'],
    ]) {
      execFileSync(
        process.execPath,
        [
          join(root, 'node_modules/typescript/bin/tsc'),
          '--noEmit',
          '--strict',
          '--exactOptionalPropertyTypes',
          '--skipLibCheck',
          'false',
          '--target',
          'es2024',
          '--module',
          moduleKind,
          '--moduleResolution',
          resolution,
          'consumer.ts',
        ],
        { cwd: runDir, stdio: 'inherit' },
      )
    }
  }

  // The core, v8, and JSON codecs must work without the optional bson and msgpackr peers.
  const minimalDir = join(temporary, 'consumer-minimal')
  installPackage(tarballPath, minimalDir, [['ioredis', 'ioredis']])
  runConsumer(minimalDir, 'minimal-consumer.mjs')

  console.log(
    `Packed JavaScript, public exports, and consumer declarations passed (${testedVersions.join(', ')}).`,
  )
} finally {
  rmSync(temporary, { recursive: true, force: true })
}
