import test from 'ava'

import { Repository, Storage } from './binding'

// inspect output is for people: walk it untyped
type Json = any

const encoder = new TextEncoder()
const json = (doc: unknown) => encoder.encode(JSON.stringify(doc))
const group = (attributes: object = {}) => json({ zarr_format: 3, node_type: 'group', attributes })
const array = (n: number) =>
  json({
    zarr_format: 3,
    node_type: 'array',
    shape: [n],
    data_type: 'uint8',
    chunk_grid: { name: 'regular', configuration: { chunk_shape: [1] } },
    chunk_key_encoding: { name: 'default', configuration: { separator: '/' } },
    fill_value: 0,
    codecs: [{ name: 'bytes' }],
  })

// small pages, so every tree has internal pages
const TINY_TREES = {
  node_leaf_target_bytes: 512,
  chunk_refs_leaf_target_bytes: 512,
  index_leaf_target_bytes: 512,
  internal_target_bytes: 256,
  root_budget_bytes: 256,
  delta_root_budget_bytes: 128,
  index_root_budget_bytes: 128,
  catalog_snapshots_low_bytes: 256,
  catalog_snapshots_high_bytes: 512,
  catalog_ops_low_bytes: 256,
  catalog_ops_high_bytes: 512,
  catalog_snapshot_leaf_target_bytes: 512,
  catalog_ops_leaf_target_bytes: 512,
  catalog_internal_target_bytes: 256,
  catalog_root_budget_bytes: 256,
}

/**
 * The root group, groups /g0../g59 and an array /arr of 200 inline chunks over 30
 * commits, then an int64 index "a" over the groups' attribute `a` and 10 commits
 * that change it, so the index has deltas.
 */
async function indexedRepo(ic3?: object) {
  const repo = await Repository.create(await Storage.newInMemory(), ic3 && { ic3 }, 3)
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', group())
  for (let i = 0; i < 60; i++) await session.store.set(`g${i}/zarr.json`, group({ a: i }))
  await session.store.set('arr/zarr.json', array(200))
  for (let i = 0; i < 200; i++) await session.store.set(`arr/c/${i}`, new Uint8Array([i]))
  await session.commit('nodes')
  for (let i = 0; i < 29; i++) {
    const s = await repo.writableSession('main')
    await s.store.set('g0/zarr.json', group({ a: 100 + i }))
    await s.commit(`commit ${i}`)
  }
  const indexing = await repo.writableSession('main')
  await indexing.createIndex({ name: 'a', valueType: 'int64', selector: '/a' })
  await indexing.commit('index')
  for (let i = 0; i < 10; i++) {
    const s = await repo.writableSession('main')
    await s.store.set(`g${i}/zarr.json`, group({ a: 1000 + i }))
    await s.commit(`index delta ${i}`)
  }
  return repo
}

let tiny: ReturnType<typeof indexedRepo> | undefined
const tinyRepo = () => (tiny ??= indexedRepo(TINY_TREES))

/** The first child page id of a tree root, or of an internal page. */
function firstChild(root: Json): string {
  const id = root.internal?.children?.entries?.[0]?.page_id
  if (typeof id !== 'string') throw new Error(`not an internal root: ${JSON.stringify(root)}`)
  return id
}

/** Follows first children from page `id` down to a leaf. */
async function leafOf(inspect: (id: string) => Promise<Json>, id: string): Promise<Json> {
  for (;;) {
    const page = await inspect(id)
    if (page.leaf) return page
    id = firstChild(page)
  }
}

test('repo info, recent and catalog/created', async (t) => {
  const repo = await tinyRepo()
  const tip = await repo.lookupBranch('main')
  const info: Json = await repo.inspectRepoInfo()
  t.is(info.header.spec_version, '3.0')
  t.is(info.header.file_type, 'repo-info')
  t.is(info.branches.main, tip)
  t.true(info.path.startsWith('catalog/roots/'))
  t.is(typeof info.version, 'number')
  t.is(typeof info.stored_bytes, 'number')

  const older: Json = await repo.inspectRepoInfo({ version: info.version - 1 })
  t.is(older.version, info.version - 1)
  t.not(older.branches.main, tip)

  const recent: Json = await repo.inspectRecent()
  t.is(recent.path, 'recent')
  t.is(recent.branches.main, tip)

  const created: Json = await repo.inspectCatalogCreated()
  t.is(created.path, 'catalog/created')
  t.is(typeof created.first_version, 'number')
  t.is(created.header, undefined)
})

test('snapshot trees lead to node and chunk-refs pages', async (t) => {
  const repo = await tinyRepo()
  const tip = await repo.lookupBranch('main')
  const snap: Json = await repo.inspectSnapshot(tip)
  t.is(snap.id, tip)
  t.is(snap.header.file_type, 'snapshot')
  t.is(snap.nodes, undefined)

  const nodes: Json = await repo.inspectNodePage(firstChild(snap.nodes_tree))
  t.is(nodes.tree, 'nodes')
  t.true(nodes.path.startsWith('nodes/'))
  const leaf = await leafOf((id) => repo.inspectNodePage(id), firstChild(snap.nodes_tree))
  t.is(leaf.leaf.entries[0].path, leaf.leaf.first_key)
  t.is(leaf.leaf.entries[0].doc.zarr_format, 3)

  const refs: Json = await repo.inspectChunkRefsPage(firstChild(snap.chunk_refs_tree))
  t.is(refs.tree, 'chunk-refs')
})

test('catalog pages from the repo info trees', async (t) => {
  const repo = await tinyRepo()
  const info: Json = await repo.inspectRepoInfo()
  const snaps: Json = await repo.inspectCatalogSnapshotsPage(firstChild(info.snapshot_tree), { full: true })
  t.is(snaps.tree, 'catalog/snapshots')
  t.true((snaps.leaf ?? snaps.internal.children).num_entries > 0)
  const ops: Json = await repo.inspectCatalogOpsPage(firstChild(info.ops_tree), { full: true })
  t.is(ops.tree, 'catalog/ops')
  t.true((ops.leaf ?? ops.internal.children).num_entries > 0)
})

test('index pages decode keys with snapshotId and indexName', async (t) => {
  const repo = await tinyRepo()
  const tip = await repo.lookupBranch('main')
  const snap: Json = await repo.inspectSnapshot(tip)
  const index = snap.indexes.find((i: Json) => i.name === 'a')
  t.is(index.kind, 'btree')
  const base = firstChild(index.tree)
  const context = { snapshotId: tip, indexName: 'a' }

  const raw = await leafOf((id) => repo.inspectIndexPage(id), base)
  t.is(raw.tree, 'indexes/base')
  t.is(typeof raw.leaf.first_key, 'string')
  const decoded = await leafOf((id) => repo.inspectIndexPage(id, context), base)
  t.is(typeof decoded.leaf.first_key.value, 'number')
  t.true(decoded.leaf.first_key.path.startsWith('/g'))

  const delta = await leafOf(
    (id) => repo.inspectIndexDeltaPage(id, { ...context, full: true }),
    firstChild(index.deltas[0].tree),
  )
  t.is(delta.tree, 'indexes/delta')
  t.is(delta.leaf.puts + delta.leaf.tombstones, delta.leaf.num_entries)
  t.true(['put', 'tombstone'].includes(delta.leaf.entries[0].op))
})

test('index pages need both snapshotId and indexName, or neither', async (t) => {
  const repo = await tinyRepo()
  const tip = await repo.lookupBranch('main')
  const message = /snapshotId and indexName/
  await t.throwsAsync(repo.inspectIndexPage(tip, { snapshotId: tip }), { message })
  await t.throwsAsync(repo.inspectIndexDeltaPage(tip, { indexName: 'a' }), { message })
})

test('pages that do not exist', async (t) => {
  const repo = await tinyRepo()
  const missing = await repo.lookupBranch('main')
  await t.throwsAsync(repo.inspectNodePage(missing))
  await t.throwsAsync(repo.inspectChunkRefsPage(missing))
  await t.throwsAsync(repo.inspectIndexPage(missing))
  await t.throwsAsync(repo.inspectIndexDeltaPage(missing))
  await t.throwsAsync(repo.inspectCatalogSnapshotsPage(missing))
  await t.throwsAsync(repo.inspectCatalogOpsPage(missing))
  await t.throwsAsync(repo.inspectNodePage('not an id'))
})

test('embedded leaves list 20 entries unless full', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, 3)
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', group())
  for (let i = 0; i < 30; i++) await session.store.set(`g${i}/zarr.json`, group({ a: i }))
  const snap = await session.commit('groups')

  const leaf = ((await repo.inspectSnapshot(snap)) as Json).nodes_tree.embedded_leaf
  t.is(leaf.num_entries, 31)
  t.is(leaf.entries.length, 20)
  t.true(leaf.entries_truncated)
  t.is(leaf.first_key, '/')
  const full = ((await repo.inspectSnapshot(snap, { full: true })) as Json).nodes_tree.embedded_leaf
  t.is(full.entries.length, 31)
  t.false(full.entries_truncated)
})

/** `doc` as JSON, with each placeholder string in `values` replaced by raw JSON text. */
function exact(doc: object, values: Record<string, string>) {
  let text = JSON.stringify(doc)
  for (const [placeholder, raw] of Object.entries(values)) text = text.replace(JSON.stringify(placeholder), raw)
  return encoder.encode(text)
}

test('integers beyond Number.MAX_SAFE_INTEGER are decimal strings', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, 3)
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', group())
  // JSON.stringify can't write these integers exactly
  const nat = {
    zarr_format: 3,
    node_type: 'array',
    shape: [4],
    data_type: 'int64',
    chunk_grid: { name: 'regular', configuration: { chunk_shape: [1] } },
    chunk_key_encoding: { name: 'default', configuration: { separator: '/' } },
    fill_value: 'NAT',
    codecs: [{ name: 'bytes', configuration: { endian: 'little' } }],
  }
  await session.store.set('nat/zarr.json', exact(nat, { NAT: '-9223372036854775808' }))
  const big = { zarr_format: 3, node_type: 'group', attributes: { t: 'BIG' } }
  await session.store.set('g/zarr.json', exact(big, { BIG: '1700000000000000001' }))
  await session.createIndex({ name: 't', valueType: 'int64', selector: '/t' })
  const snap = await session.commit('large integers')

  const info: Json = await repo.inspectSnapshot(snap)
  const node = info.nodes_tree.embedded_leaf.entries.find((e: Json) => e.path === '/nat')
  t.is(node.doc.fill_value, '-9223372036854775808')
  t.deepEqual(node.doc.shape, [4])
  const index = info.indexes.find((i: Json) => i.name === 't')
  // indexed in the commit that created the index, so in a delta
  t.deepEqual(index.deltas[0].tree.embedded_leaf.entries[0], {
    key: { value: '1700000000000000001', path: '/g' },
    op: 'put',
  })
})

test('spec version 2 objects, and the spec version 3 only methods', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, 2)
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', group())
  await session.store.set('arr/zarr.json', array(4))
  for (let i = 0; i < 4; i++) await session.store.set(`arr/c/${i}`, new Uint8Array([i]))
  const snap = await session.commit('v2')

  const info: Json = await repo.inspectRepoInfo()
  t.is(info.branches.main, snap)
  const snapshot: Json = await repo.inspectSnapshot(snap)
  t.is(snapshot.id, snap)
  t.true(Array.isArray(snapshot.nodes))
  const [manifest] = await repo.lookupManifestFiles(snap)
  const inspected: Json = await repo.inspectManifest(manifest.id)
  t.is(inspected.id, manifest.id)
  const txLog: Json = await repo.inspectTransactionLog(snap)
  t.is(txLog.header.file_type, 'transaction-log')

  const v3Only = /spec version 3/i
  await t.throwsAsync(repo.inspectRepoInfo({ version: 1 }), { message: v3Only })
  await t.throwsAsync(repo.inspectRecent(), { message: v3Only })
  await t.throwsAsync(repo.inspectCatalogCreated(), { message: v3Only })
  await t.throwsAsync(repo.inspectNodePage(snap), { message: v3Only })
  await t.throwsAsync(repo.inspectChunkRefsPage(snap), { message: v3Only })
  await t.throwsAsync(repo.inspectIndexPage(snap), { message: v3Only })
  await t.throwsAsync(repo.inspectIndexDeltaPage(snap), { message: v3Only })
  await t.throwsAsync(repo.inspectCatalogSnapshotsPage(snap), { message: v3Only })
  await t.throwsAsync(repo.inspectCatalogOpsPage(snap), { message: v3Only })
})

test('manifests and transaction logs are not inspectable on spec version 3', async (t) => {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, 3)
  const tip = await repo.lookupBranch('main')
  await t.throwsAsync(repo.inspectManifest(tip))
  await t.throwsAsync(repo.inspectTransactionLog(tip))
})
