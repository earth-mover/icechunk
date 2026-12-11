import test from 'ava'

import { Repository, Storage } from './binding'
import type { Diff } from '../index'

const encoder = new TextEncoder()
const json = (doc: unknown) => encoder.encode(JSON.stringify(doc))
const group = (attributes: object = {}) => json({ zarr_format: 3, node_type: 'group', attributes })
const array = json({
  zarr_format: 3,
  node_type: 'array',
  shape: [8],
  data_type: 'uint8',
  chunk_grid: { name: 'regular', configuration: { chunk_shape: [1] } },
  chunk_key_encoding: { name: 'default', configuration: { separator: '/' } },
  fill_value: 0,
  codecs: [{ name: 'bytes' }],
})

async function chunksOf(diff: Diff, path: string): Promise<number[][]> {
  const coords: number[][] = []
  for await (const c of diff.updatedChunksOf(path)) coords.push(c)
  return coords
}

/** Two commits on main: the snapshot before the second, and the repository. */
async function twoCommits(specVersion?: number) {
  const repo = await Repository.create(await Storage.newInMemory(), undefined, specVersion)
  const first = await repo.writableSession('main')
  await first.store.set('zarr.json', group())
  await first.store.set('g/zarr.json', group())
  await first.store.set('old/zarr.json', group())
  await first.store.set('a/zarr.json', array)
  for (const i of [0, 1, 2]) await first.store.set(`a/c/${i}`, new Uint8Array([i]))
  const before = await first.commit('first')

  const second = await repo.writableSession('main')
  await second.store.set('g/zarr.json', group({ changed: true }))
  await second.store.delete('old/zarr.json')
  await second.store.set('b/zarr.json', array)
  for (const i of [3, 5]) await second.store.set(`b/c/${i}`, new Uint8Array([i]))
  await second.store.set('a/c/1', new Uint8Array([10]))
  await second.store.set('a/c/7', new Uint8Array([7]))
  await second.store.delete('a/c/2')
  await second.commit('second')
  return { repo, before }
}

for (const specVersion of [undefined, 2]) {
  const label = specVersion === undefined ? 'spec version 3' : `spec version ${specVersion}`

  test(`a diff lists nodes and reads chunks on demand (${label})`, async (t) => {
    const { repo, before } = await twoCommits(specVersion)
    const diff = await repo.diff({ fromSnapshotId: before, toBranch: 'main' })
    t.deepEqual(diff.newGroups, [])
    t.deepEqual(diff.newArrays, ['/b'])
    t.deepEqual(diff.deletedGroups, ['/old'])
    t.deepEqual(diff.deletedArrays, [])
    t.deepEqual(diff.updatedGroups, ['/g'])
    t.deepEqual(diff.updatedArrays, [])
    t.deepEqual(diff.movedNodes, [])
    t.deepEqual(diff.arraysWithUpdatedChunks, ['/a', '/b'])

    t.deepEqual(await chunksOf(diff, '/a'), [[1], [2], [7]])
    t.deepEqual(await chunksOf(diff, '/b'), [[3], [5]])
    t.deepEqual(await chunksOf(diff, '/g'), [])
    t.deepEqual(await chunksOf(diff, '/nope'), [])
    t.deepEqual(await diff.updatedChunks(), { '/a': [[1], [2], [7]], '/b': [[3], [5]] })
    // reading one array again works after reading them all
    t.deepEqual(await chunksOf(diff, '/a'), [[1], [2], [7]])
    t.throws(() => diff.updatedChunksOf('no leading slash'))
  })

  test(`breaking out of the iteration ends it (${label})`, async (t) => {
    const { repo, before } = await twoCommits(specVersion)
    const diff = await repo.diff({ fromSnapshotId: before, toBranch: 'main' })
    const chunks = diff.updatedChunksOf('/a')
    for await (const c of chunks) {
      t.deepEqual(c, [1])
      break
    }
    const rest: number[][] = []
    for await (const c of chunks) rest.push(c)
    t.deepEqual(rest, [])
  })
}

test('a spec version 3 diff goes either way between any two versions', async (t) => {
  const { repo, before } = await twoCommits()
  const back = await repo.diff({ fromBranch: 'main', toSnapshotId: before })
  t.deepEqual(back.newGroups, ['/old'])
  t.deepEqual(back.deletedArrays, ['/b'])
  t.deepEqual(back.arraysWithUpdatedChunks, ['/a'])
  t.deepEqual(await chunksOf(back, '/a'), [[1], [2], [7]])
})

test('a diff lists the moved roots', async (t) => {
  const { repo } = await twoCommits()
  const before = await repo.lookupBranch('main')
  const session = await repo.rearrangeSession('main')
  await session.moveNode('/g', '/h')
  await session.commit('move')
  const diff = await repo.diff({ fromSnapshotId: before, toBranch: 'main' })
  t.deepEqual(diff.movedNodes, [{ from: '/g', to: '/h' }])
  t.deepEqual(diff.arraysWithUpdatedChunks, [])
})

test('session status still reports every changed chunk', async (t) => {
  const { repo } = await twoCommits()
  const session = await repo.writableSession('main')
  await session.store.set('a/c/4', new Uint8Array([4]))
  const status = await session.status()
  t.deepEqual(status.updatedChunks, { '/a': [[4]] })
})
