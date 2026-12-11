import test from 'ava'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'

import { fetchStorageBackend } from '../fetch-storage-backend.mjs'
import { Repository, Storage, wasmBindgen } from './binding'
import type { StorageVersionInfo } from './binding'

// members in the order a commit stores them, so it reads back byte for byte
const GROUP = new TextEncoder().encode('{"node_type":"group","zarr_format":3}')

/**
 * An object store kept in a JS Map, implementing the conditional-write rules
 * icechunk relies on to update branches safely:
 *  - no `previousVersion`: overwrite
 *  - a `previousVersion` with no etag/generation: create only if missing
 *  - otherwise: write only if the etag still matches
 * A failed condition is `not_on_latest_version`. This is what a fetch backend
 * talking to S3 (or to a proxy in front of it) must reproduce.
 */
function memoryBackend({ writeDelayMs = 0 } = {}) {
  const objects = new Map<string, { data: Uint8Array; etag: string; modified: Date }>()
  const stats = { conditionalPuts: 0, rejectedPuts: 0 }
  // After `raceNextUpdates`, the first conditional update waits for a second one,
  // so two writers both read the same version before either writes. The
  // updates are etag-conditional writes (spec version 2 refs) and the create-only
  // writes of a root under `catalog/roots/` (spec version 3 commits).
  let raceUpdates = false
  const raceNextUpdates = () => {
    raceUpdates = true
  }
  let releaseFirstUpdate: (() => void) | undefined
  const barrier = async (path: string, previous: StorageVersionInfo | null | undefined) => {
    const commitsRoot = previous != null && path.startsWith('catalog/roots/')
    if (!raceUpdates || (previous?.etag == null && !commitsRoot)) return
    if (releaseFirstUpdate) return releaseFirstUpdate()
    await new Promise<void>((resolve) => {
      releaseFirstUpdate = resolve
      setTimeout(resolve, 5000)
    })
  }
  let nextEtag = 0
  // with `denyMissing`, a missing key is denied, as S3/GCS answer a reader that can't list
  let denied = false
  const denyMissing = () => {
    denied = true
  }
  const missing = (path: string) => new Error(`${denied ? 'AccessDenied' : 'ObjectNotFound'}: ${path}`)
  const write = (path: string, data: Uint8Array) => {
    const etag = `"${++nextEtag}"`
    objects.set(path, { data: new Uint8Array(data), etag, modified: new Date() })
    return { kind: 'updated', newVersion: { etag } }
  }
  const conflicts = (path: string, previous: StorageVersionInfo | null | undefined) => {
    if (previous == null) return false
    stats.conditionalPuts++
    const current = objects.get(path)
    const failed =
      previous.etag == null && previous.generation == null ? current !== undefined : current?.etag !== previous.etag
    if (failed) stats.rejectedPuts++
    return failed
  }

  const backend = {
    canWrite: async () => true,
    getObjectRange: async (
      _err: null,
      { path, rangeStart, rangeEnd }: { path: string; rangeStart?: number | null; rangeEnd?: number | null },
    ) => {
      const object = objects.get(path)
      if (!object) throw missing(path)
      return {
        data: object.data.slice(rangeStart ?? 0, rangeEnd ?? object.data.length),
        version: { etag: object.etag },
      }
    },
    putObject: async (
      _err: null,
      { path, data, previousVersion }: { path: string; data: Uint8Array; previousVersion?: StorageVersionInfo | null },
    ) => {
      await barrier(path, previousVersion)
      if (writeDelayMs) await new Promise((resolve) => setTimeout(resolve, writeDelayMs))
      return conflicts(path, previousVersion) ? { kind: 'not_on_latest_version' } : write(path, data)
    },
    copyObject: async (
      _err: null,
      { from, to, version }: { from: string; to: string; version: StorageVersionInfo },
    ) => {
      const source = objects.get(from)
      if (!source) throw missing(from)
      return source.etag !== version.etag ? { kind: 'not_on_latest_version' } : write(to, source.data)
    },
    listObjects: async (_err: null, prefix: string) =>
      [...objects.entries()]
        .filter(([path]) => path.startsWith(prefix))
        .map(([path, o]) => ({ id: path.slice(prefix.length), createdAt: o.modified, sizeBytes: o.data.length })),
    deleteBatch: async (
      _err: null,
      { prefix, batch }: { prefix: string; batch: Array<{ id: string; size: number }> },
    ) => {
      let deletedObjects = 0
      let deletedBytes = 0
      for (const { id, size } of batch) {
        if (objects.delete(prefix + id)) {
          deletedObjects++
          deletedBytes += size
        }
      }
      return { deletedObjects, deletedBytes }
    },
    getObjectLastModified: async (_err: null, path: string) => {
      const object = objects.get(path)
      if (!object) throw missing(path)
      return object.modified
    },
    getObjectConditional: async (
      _err: null,
      { path, previousVersion }: { path: string; previousVersion?: StorageVersionInfo | null },
    ) => {
      const object = objects.get(path)
      if (!object) throw missing(path)
      if (previousVersion?.etag === object.etag) return { kind: 'on_latest_version' }
      return { kind: 'modified', data: object.data, newVersion: { etag: object.etag } }
    },
  }
  const storage = () => Storage.newCustom(backend as unknown as Parameters<typeof Storage.newCustom>[0])
  return { storage, stats, objects, denyMissing, raceNextUpdates }
}

/** A spec version 3 repository with one commit on `main`, and that commit. */
async function committedRepo(backend: ReturnType<typeof memoryBackend>) {
  const repo = await Repository.create(backend.storage(), undefined, 3)
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', GROUP)
  return session.commit('one')
}

/**
 * Serves `objects` over HTTP as a bucket that grants reads but not listing:
 * a missing key, or a listing, is 403.
 */
async function withNoListBucket(
  objects: ReturnType<typeof memoryBackend>['objects'],
  fn: (baseUrl: string) => Promise<void>,
) {
  const server = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost')
    const object = url.pathname.startsWith('/repo/') ? objects.get(url.pathname.slice('/repo/'.length)) : undefined
    if (!object) {
      res.writeHead(403)
      res.end()
      return
    }
    const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? '')
    const start = range ? Number(range[1]) : 0
    const end = range?.[2] ? Number(range[2]) + 1 : object.data.length
    res.writeHead(range ? 206 : 200, { ETag: object.etag, 'Last-Modified': object.modified.toUTCString() })
    res.end(req.method === 'HEAD' ? undefined : object.data.slice(start, end))
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo
  try {
    await fn(`http://127.0.0.1:${port}/repo`)
  } finally {
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
  }
}

test('writes, commits and reopens through a JS storage', async (t) => {
  const backend = memoryBackend()
  const repo = await Repository.create(backend.storage())
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', GROUP)
  const snapshot = await session.commit('from JS storage')
  t.true(backend.objects.size > 0)

  // a fresh Storage and Repository over the same objects
  const reopened = await Repository.open(backend.storage())
  t.is(await reopened.lookupBranch('main'), snapshot)
  const readonly = await reopened.readonlySession({ branch: 'main' })
  t.deepEqual(await readonly.store.get('zarr.json'), GROUP)
  const ancestry = await reopened.ancestry({ branch: 'main' })
  t.deepEqual(
    ancestry.map((s) => s.message),
    ['from JS storage', 'Repository initialized'],
  )
})

test('a JS storage that denies missing keys opens a spec version 3 repository', async (t) => {
  const backend = memoryBackend()
  const snapshot = await committedRepo(backend)
  backend.denyMissing()
  const reopened = await Repository.open(backend.storage())
  t.is(await reopened.lookupBranch('main'), snapshot)
})

test('fetch storage opens a spec version 3 repository in a bucket that denies listing', async (t) => {
  const backend = memoryBackend()
  const snapshot = await committedRepo(backend)
  await withNoListBucket(backend.objects, async (baseUrl) => {
    const storage = Storage.newCustom(
      fetchStorageBackend(baseUrl) as unknown as Parameters<typeof Storage.newCustom>[0],
    )
    const repo = await Repository.open(storage)
    t.is(await repo.lookupBranch('main'), snapshot)
    const readonly = await repo.readonlySession({ branch: 'main' })
    t.deepEqual(await readonly.store.get('zarr.json'), GROUP)
  })
})

test('a commit on a stale session is a conflict, and rebasing resolves it', async (t) => {
  const backend = memoryBackend()
  // FIXME(ic3): pinned to spec version 2: `Session.rebase` is not available in ic3
  await Repository.create(backend.storage(), undefined, 2)
  // two writers that do not share any in-memory state
  const [a, b] = await Promise.all([Repository.open(backend.storage()), Repository.open(backend.storage())])
  const sessionA = await a.writableSession('main')
  const sessionB = await b.writableSession('main')
  await sessionA.store.set('zarr.json', GROUP)
  await sessionA.store.set('a/zarr.json', GROUP)
  await sessionB.store.set('b/zarr.json', GROUP)

  await sessionA.commit('a')
  await t.throwsAsync(sessionB.commit('b'))
  await sessionB.rebase()
  await sessionB.commit('b')

  const latest = await (await Repository.open(backend.storage())).readonlySession({ branch: 'main' })
  t.deepEqual(await latest.store.get('a/zarr.json'), GROUP)
  t.deepEqual(await latest.store.get('b/zarr.json'), GROUP)
  t.true(backend.stats.conditionalPuts > 0, 'branch updates must be conditional writes')
})

test('when two commits race, the storage rejects one write and only one commit lands', async (t) => {
  const backend = memoryBackend()
  await Repository.create(backend.storage())
  const [a, b] = await Promise.all([Repository.open(backend.storage()), Repository.open(backend.storage())])
  const sessions = await Promise.all([a.writableSession('main'), b.writableSession('main')])
  await sessions[0].store.set('zarr.json', GROUP)
  await sessions[1].store.set('zarr.json', GROUP)

  backend.raceNextUpdates()
  const results = await Promise.allSettled(sessions.map((s, i) => s.commit(`writer ${i}`)))
  t.true(backend.stats.rejectedPuts > 0, 'the storage must have rejected the losing write')
  const landed = results.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : []))
  t.is(landed.length, 1, JSON.stringify(results.map((r) => r.status === 'rejected' && String(r.reason))))
  t.is(await (await Repository.open(backend.storage())).lookupBranch('main'), landed[0])
})

// napi getters block until the commit releases the session; the browser build
// cannot block, so they report the state from before the commit instead of
// throwing. (Not run on napi: blocking the JS thread there would deadlock
// against this JS storage's callbacks.)
const browserOnly = wasmBindgen ? test : test.skip
browserOnly('session getters keep answering while a commit holds the session', async (t) => {
  const backend = memoryBackend({ writeDelayMs: 20 })
  const repo = await Repository.create(backend.storage())
  const session = await repo.writableSession('main')
  await session.store.set('zarr.json', GROUP)
  const before = session.snapshotId
  t.true(session.hasUncommittedChanges)

  const committing = session.commit('slow')
  await new Promise((resolve) => setTimeout(resolve, 5)) // the commit is now waiting on a write
  t.is(session.snapshotId, before)
  t.true(session.hasUncommittedChanges)
  t.is(session.branch, 'main')

  const snapshot = await committing
  t.is(session.snapshotId, snapshot)
  t.false(session.hasUncommittedChanges)
})
