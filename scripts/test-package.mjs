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

// ioredis-v5.3 pins the oldest supported release.
const peerTargets = [
  { ioredis: 'ioredis-v5.3', ioredisMajor: 5, bson: 'bson-v6', bsonMajor: 6, minimum: true },
  { ioredis: 'ioredis', ioredisMajor: 6, bson: 'bson', bsonMajor: 7 },
]

// redis-v6.0 pins the oldest supported release.
const nodeRedisTargets = [
  { redis: 'redis-v6.0', redisMajor: 6, minimum: true },
  { redis: 'redis', redisMajor: 6 },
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

function typecheck(runDir, file) {
  copyFileSync(join(root, 'tests/package', file), join(runDir, file))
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
        file,
      ],
      { cwd: runDir, stdio: 'inherit' },
    )
  }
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

  // The core, v8, and JSON codecs must work without the optional bson, msgpackr, and redis peers.
  const minimalDir = join(temporary, 'consumer-minimal')
  const installed = installPackage(tarballPath, minimalDir, [['ioredis', 'ioredis']])
  runConsumer(minimalDir, 'minimal-consumer.mjs')

  const manifest = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'))
  assert.equal(manifest.name, 'swr-redis')
  assert.equal(manifest.main, './dist/index.js')
  assert.equal(manifest.types, './dist/index.d.ts')
  assert.equal(manifest.peerDependencies?.ioredis, '^5.3.1 || ^6.0.0')
  assert.equal(manifest.peerDependencies?.redis, '^6.0.0')
  for (const optional of ['ioredis', 'msgpackr', 'redis']) {
    assert.equal(manifest.peerDependenciesMeta?.[optional]?.optional, true)
  }
  assert.equal(manifest.sideEffects, false)
  for (const entry of Object.values(manifest.exports)) {
    assert.equal(entry.source, undefined)
    const mapPath = join(installed, `${entry.types}.map`)
    const map = JSON.parse(readFileSync(mapPath, 'utf8'))
    const sourcePath = entry.types.replace(/^\.\/dist\//, './src/').replace(/\.d\.ts$/, '.ts')
    assert.deepEqual(
      map.sources.map((source) => join(dirname(mapPath), source)),
      [join(installed, sourcePath)],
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

  for (const target of peerTargets) {
    const runDir = join(temporary, `consumer-${target.ioredis}`)
    installPackage(tarballPath, runDir, [
      ['bson', target.bson],
      ['ioredis', target.ioredis],
      ['msgpackr', 'msgpackr'],
      ['@types', '@types'],
    ])
    const ioredisVersion = installedVersion(runDir, 'ioredis', target.ioredisMajor)
    if (target.minimum) {
      assert.equal(`^${ioredisVersion}`, manifest.peerDependencies.ioredis.split(' || ')[0])
    }
    const bsonVersion = installedVersion(runDir, 'bson', target.bsonMajor)
    testedVersions.push(`ioredis ${ioredisVersion} + bson ${bsonVersion}`)
    runConsumer(runDir, 'consumer.mjs')
    typecheck(runDir, 'consumer.ts')
  }

  for (const target of nodeRedisTargets) {
    const runDir = join(temporary, `consumer-${target.redis}`)
    installPackage(tarballPath, runDir, [
      ['redis', target.redis],
      ['@types', '@types'],
    ])
    const redisVersion = installedVersion(runDir, 'redis', target.redisMajor)
    if (target.minimum) {
      assert.equal(`^${redisVersion}`, manifest.peerDependencies.redis)
    }
    testedVersions.push(`redis ${redisVersion}`)
    runConsumer(runDir, 'node-redis-consumer.mjs')
    typecheck(runDir, 'node-redis-consumer.ts')
  }

  console.log(
    `Packed JavaScript, public exports, and consumer declarations passed (${testedVersions.join(', ')}).`,
  )
} finally {
  rmSync(temporary, { recursive: true, force: true })
}
