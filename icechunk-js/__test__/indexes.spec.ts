import test from 'ava'

import { Repository, Storage } from './binding'
import type { IndexDefinition, ListedIndex, Query, Session } from '../index'

const N_GRANULES = 60
const WHERE: IndexDefinition['where'] = { and: [{ node_type: 'group' }, { path_glob: '/2025/*/*/*' }] }

interface Attrs {
  datetime: string
  tile: string
  cloud: number
}

const encoder = new TextEncoder()
const json = (doc: unknown) => encoder.encode(JSON.stringify(doc))
const group = (attributes: object = {}) => json({ zarr_format: 3, node_type: 'group', attributes })

function granulePath(i: number): string {
  return `/2025/07/${String(1 + (i % 28)).padStart(2, '0')}/G${String(i).padStart(4, '0')}`
}

function granuleAttrs(i: number): Attrs {
  const day = String(1 + (i % 28)).padStart(2, '0')
  const hour = String(i % 24).padStart(2, '0')
  const minute = String((i * 7) % 60).padStart(2, '0')
  return {
    datetime: `2025-07-${day}T${hour}:${minute}:00Z`,
    tile: `T${String(i % 5).padStart(2, '0')}`,
    cloud: (i * 37) % 101,
  }
}

async function writeGroups(session: Session, paths: Iterable<string>) {
  const groups = new Set<string>()
  for (const path of paths) {
    const parts = path.split('/').slice(1, -1)
    for (let n = 1; n <= parts.length; n++) groups.add(parts.slice(0, n).join('/'))
  }
  await session.store.set('zarr.json', group())
  for (const g of groups) await session.store.set(`${g}/zarr.json`, group())
}

async function granules() {
  const repo = await Repository.create(await Storage.newInMemory())
  const session = await repo.writableSession('main')
  const attrs = new Map<string, Attrs>()
  for (let i = 0; i < N_GRANULES; i++) attrs.set(granulePath(i), granuleAttrs(i))
  await writeGroups(session, attrs.keys())
  for (const [path, a] of attrs) await session.store.set(`${path.slice(1)}/zarr.json`, group(a))
  await session.createIndex({
    name: 'datetime',
    valueType: 'timestamp',
    selector: '/datetime',
    where: WHERE,
    strict: true,
  })
  await session.createIndex({ name: 'tile', valueType: 'string', selector: '/tile', where: WHERE })
  await session.createIndex({ name: 'cloud', valueType: 'int64', selector: '/cloud', where: WHERE })
  await session.commit('granules')
  return { repo, attrs }
}

function matches(q: Query, a: Attrs): boolean {
  const value = (index: string, v: unknown) =>
    index === 'datetime' ? new Date(v as string | Date).getTime() : (v as string | number)
  if ('eq' in q) return value(q.eq.index, a[q.eq.index as keyof Attrs]) === value(q.eq.index, q.eq.value)
  if ('range' in q) {
    const { index, lo, hi } = q.range
    const x = value(index, a[index as keyof Attrs])
    return (lo === undefined || value(index, lo) <= x) && (hi === undefined || x < value(index, hi))
  }
  if ('and' in q) return q.and.every((i) => matches(i, a))
  if ('or' in q) return q.or.some((i) => matches(i, a))
  throw new Error(`no oracle for ${JSON.stringify(q)}`)
}

// every granule is at the same depth, where node-key order is segment by segment
function oracle(attrs: Map<string, Attrs>, q: Query): string[] {
  const cmp = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0)
  return [...attrs]
    .filter(([, a]) => matches(q, a))
    .map(([path]) => path)
    .sort((a, b) => {
      const [sa, sb] = [a.split('/'), b.split('/')]
      for (let i = 0; i < sa.length; i++) if (sa[i] !== sb[i]) return cmp(sa[i], sb[i])
      return 0
    })
}

const QUERIES: Query[] = [
  { eq: { index: 'tile', value: 'T03' } },
  { eq: { index: 'cloud', value: 74 } },
  { range: { index: 'cloud', lo: 20, hi: 60 } },
  { range: { index: 'cloud', hi: 10 } },
  { range: { index: 'datetime', lo: new Date('2025-07-10T00:00:00Z'), hi: '2025-07-20T00:00:00Z' } },
  { and: [{ eq: { index: 'tile', value: 'T01' } }, { range: { index: 'cloud', lo: 50 } }] },
  {
    or: [
      { eq: { index: 'tile', value: 'T00' } },
      { range: { index: 'datetime', lo: new Date('2025-07-27T00:00:00Z') } },
    ],
  },
]

test('queries match a brute-force oracle, in every output', async (t) => {
  const { repo, attrs } = await granules()
  const session = await repo.readonlySession({ branch: 'main' })
  for (const q of QUERIES) {
    const expected = oracle(attrs, q)
    t.true(expected.length > 0, JSON.stringify(q))
    t.deepEqual(await session.query(q), expected, JSON.stringify(q))
    t.is(await session.queryCount(q), expected.length)
    const records = await session.queryRecords(q)
    t.deepEqual(
      records.map((r) => r.path),
      expected,
    )
    for (const { path, zarrJson } of records) {
      t.like(zarrJson, { zarr_format: 3, node_type: 'group', attributes: attrs.get(path) })
    }
  }
})

test('limit keeps the first paths and records; the count ignores it', async (t) => {
  const { repo, attrs } = await granules()
  const session = await repo.readonlySession({ branch: 'main' })
  const q: Query = { range: { index: 'cloud', lo: 10 } }
  const all = oracle(attrs, q)
  t.deepEqual(await session.query(q, 3), all.slice(0, 3))
  t.deepEqual(
    (await session.queryRecords(q, 2)).map((r) => r.path),
    all.slice(0, 2),
  )
  t.is(await session.queryCount(q), all.length)
})

test('list, rename and drop indexes', async (t) => {
  const { repo } = await granules()
  const listed = await (await repo.readonlySession({ branch: 'main' })).listIndexes()
  t.deepEqual(listed.map((i) => i.name).sort(), ['cloud', 'datetime', 'tile'])
  const datetime = listed.find((i) => i.name === 'datetime') as Extract<ListedIndex, { unsupported: false }>
  t.regex(datetime.id, /^[0-9a-f]+$/)
  t.deepEqual(datetime, {
    id: datetime.id,
    unsupported: false,
    name: 'datetime',
    kind: 'btree',
    valueType: 'timestamp',
    selector: '/datetime',
    where: WHERE,
    transforms: [],
    strict: true,
    indexMissing: false,
  })

  const session = await repo.writableSession('main')
  await session.renameIndex('tile', 'mgrs_tile')
  await session.dropIndex('cloud')
  await session.commit('rename and drop')
  const after = await repo.readonlySession({ branch: 'main' })
  const renamed = await after.listIndexes()
  t.deepEqual(renamed.map((i) => i.name).sort(), ['datetime', 'mgrs_tile'])
  // a rename keeps the index's id and entries
  t.is(renamed.find((i) => i.name === 'datetime')?.id, datetime.id)
  t.true((await after.queryCount({ eq: { index: 'mgrs_tile', value: 'T00' } })) > 0)
  await t.throwsAsync(after.query({ eq: { index: 'cloud', value: 1 } }))
})

test('missing finds the nodes without a value', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory())
  const session = await repo.writableSession('main')
  await writeGroups(session, ['/a/x', '/a/y', '/a/z'])
  await session.store.set('a/x/zarr.json', group({ version: 1 }))
  await session.store.set('a/y/zarr.json', group())
  await session.store.set('a/z/zarr.json', group({ version: 2 }))
  await session.createIndex({
    name: 'version',
    valueType: 'int64',
    selector: '/version',
    where: { path_glob: '/a/*' },
    indexMissing: true,
  })
  await session.commit('versions')
  const read = await repo.readonlySession({ branch: 'main' })
  t.deepEqual(await read.query({ missing: { index: 'version' } }), ['/a/y'])
  t.deepEqual(await read.query({ range: { index: 'version', lo: 0 } }), ['/a/x', '/a/z'])
})

test('a transform and an array metadata selector', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory())
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', group())
  const array = (dataType: string, score: number) =>
    json({
      zarr_format: 3,
      node_type: 'array',
      shape: [4],
      data_type: dataType,
      chunk_grid: { name: 'regular', configuration: { chunk_shape: [4] } },
      chunk_key_encoding: { name: 'default', configuration: { separator: '/' } },
      fill_value: 0,
      codecs: [{ name: 'bytes', configuration: { endian: 'little' } }],
      attributes: { score },
    })
  await session.store.set('f/zarr.json', array('float32', 2.7))
  await session.store.set('i/zarr.json', array('int32', 3.2))
  await session.createIndex({ name: 'dtype', valueType: 'string', selector: { meta: 'dtype' } })
  await session.createIndex({ name: 'score', valueType: 'int64', selector: '/score', transforms: [{ round: 'floor' }] })
  await session.commit('arrays')
  const read = await repo.readonlySession({ branch: 'main' })
  t.deepEqual(await read.query({ eq: { index: 'dtype', value: 'float32' } }), ['/f'])
  t.deepEqual(await read.query({ eq: { index: 'score', value: 3 } }), ['/i'])
  const score = (await read.listIndexes()).find((i) => i.name === 'score')
  t.like(score, { selector: '/score', transforms: [{ round: 'floor' }] })
})

test('index stats and compaction', async (t) => {
  const { repo, attrs } = await granules()
  // a second commit gives the indexes a delta
  const session = await repo.writableSession('main')
  const path = granulePath(0)
  const changed = { ...attrs.get(path)!, cloud: 100 }
  await session.store.set(`${path.slice(1)}/zarr.json`, group(changed))
  attrs.set(path, changed)
  await session.commit('cloudier')

  const stats = (await (await repo.readonlySession({ branch: 'main' })).indexStats()).indexes
  t.deepEqual(stats.map((s) => s.name).sort(), ['cloud', 'datetime', 'tile'])
  const cloud = stats.find((s) => s.name === 'cloud')!
  t.like(cloud, { kind: 'btree', kindVersion: 1, unsupported: false, valueType: 'int64' })
  for (const key of ['entries', 'height', 'objects', 'storedBytes'] as const) t.is(typeof cloud[key], 'number')
  t.true(cloud.deltas!.length > 0)
  t.like(cloud.deltas![0], { tier: cloud.deltas![0].tier, puts: cloud.deltas![0].puts })

  await t.throwsAsync(repo.compactIndexes('main', { indexes: ['nope'] }))
  await t.throwsAsync(repo.compactIndexes('main', { scope: 'everything' as 'all' }))
  const compacted = await repo.compactIndexes('main', { indexes: ['cloud'] })
  t.is(typeof compacted, 'string')
  t.is(await repo.lookupBranch('main'), compacted!)
  t.is(await repo.compactIndexes('main', { indexes: ['cloud'] }), null)
  const after = await repo.readonlySession({ branch: 'main' })
  t.deepEqual((await after.indexStats()).indexes.find((s) => s.name === 'cloud')?.deltas, [])
  for (const q of QUERIES) t.deepEqual(await after.query(q), oracle(attrs, q), JSON.stringify(q))
  t.is(typeof (await repo.compactIndexes('main')), 'string')
})

test('bad arguments reject the returned promise', async (t) => {
  const { repo } = await granules()
  const session = await repo.writableSession('main')
  const rejects = (p: Promise<unknown>, message: RegExp) => t.throwsAsync(p, { message })
  await rejects(session.query({ nope: {} } as unknown as Query), /invalid query/)
  await rejects(session.queryCount({ eq: { index: 'cloud', value: 1n } } as unknown as Query), /BigInt/)
  await rejects(
    session.createIndex({ name: 'x', valueType: 'int64', selector: '/x', colour: 'red' } as IndexDefinition),
    /unknown field `colour`/,
  )
  await rejects(session.createIndex({ name: 'x', valueType: 'int64' } as IndexDefinition), /selector/)
})

test('indexes need a spec version 3 repository', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, 2)
  const session = await repo.writableSession('main')
  await t.throwsAsync(session.createIndex({ name: 'x', valueType: 'int64', selector: '/x' }))
  await t.throwsAsync(session.query({ eq: { index: 'x', value: 1 } }))
})

test('spec version 3 settings round-trip through the repository config', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), { ic3: { root_budget_bytes: 4096 } }, 3)
  t.is(repo.config.ic3?.root_budget_bytes, 4096)
})
