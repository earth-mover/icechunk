import test from 'ava'
import { readFile, mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join, normalize } from 'node:path'
import * as zarr from 'zarrita'

import { Repository, Storage, wasmBindgen } from './binding'

const { fetchStorageBackend }: { fetchStorageBackend: (baseUrl: string) => any } = await import(
  new URL('../fetch-storage-backend.mjs', import.meta.url).href
)

/** How the test server answers a `Range` header. */
type RangeMode =
  | 'honor' // 206 with the requested bytes and Content-Range
  | 'ignore' // 200 with the whole object, like `python -m http.server`
  | 'hide-content-range' // 206, but Content-Range not exposed (CORS)
  | 'wrong-content-range' // 206 with the right bytes but a Content-Range for other bytes
  | 'short' // 206 with one byte fewer than requested, and no Content-Range

/** An HTTP server for the files under `root` (or in `files`), answering ranges as `mode` says. */
async function serve(source: { root: string } | { files: Record<string, Uint8Array> }) {
  let mode: RangeMode = 'honor'
  const server = createServer(async (req, res) => {
    const path = decodeURIComponent(new URL(req.url!, 'http://x').pathname).replace(/^\/+/, '')
    let body: Uint8Array
    if ('files' in source) {
      if (!(path in source.files)) return res.writeHead(404).end()
      body = source.files[path]
    } else {
      const file = normalize(join(source.root, path))
      if (!file.startsWith(source.root)) return res.writeHead(403).end()
      try {
        body = await readFile(file)
      } catch {
        return res.writeHead(404).end()
      }
    }
    const headers = { ETag: '"v1"' }
    const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? '')
    if (!range || mode === 'ignore') return res.writeHead(200, headers).end(body)
    const start = Number(range[1])
    const end = range[2] === '' ? body.length - 1 : Math.min(Number(range[2]), body.length - 1)
    const contentRange = { 'Content-Range': `bytes ${start}-${end}/${body.length}` }
    switch (mode) {
      case 'honor':
        return res.writeHead(206, { ...headers, ...contentRange }).end(body.subarray(start, end + 1))
      case 'hide-content-range':
        return res.writeHead(206, headers).end(body.subarray(start, end + 1))
      case 'wrong-content-range':
        return res
          .writeHead(206, { ...headers, 'Content-Range': `bytes ${start + 1}-${end + 1}/${body.length}` })
          .end(body.subarray(start, end + 1))
      case 'short':
        return res.writeHead(206, headers).end(body.subarray(start, end))
    }
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    setMode: (m: RangeMode) => {
      mode = m
    },
    close: () => new Promise((resolve) => server.close(resolve)),
  }
}

const OBJECT = Uint8Array.from({ length: 100 }, (_, i) => i)

async function getRange(base: string, rangeStart?: number, rangeEnd?: number) {
  const { data } = await fetchStorageBackend(base).getObjectRange(null, { path: 'obj', rangeStart, rangeEnd })
  return [...data]
}

test('getObjectRange accepts a correct 206, with or without a visible Content-Range', async (t) => {
  const server = await serve({ files: { obj: OBJECT } })
  t.teardown(server.close)
  for (const mode of ['honor', 'hide-content-range'] as const) {
    server.setMode(mode)
    t.deepEqual(await getRange(server.url, 10, 14), [10, 11, 12, 13], mode)
    t.deepEqual(await getRange(server.url, 96), [96, 97, 98, 99], mode)
  }
})

test('getObjectRange rejects a 200 from a server that ignores Range', async (t) => {
  const server = await serve({ files: { obj: OBJECT } })
  t.teardown(server.close)
  server.setMode('ignore')
  const ignored = { message: /requires HTTP 206, received 200: the server ignored the Range header/ }
  await t.throwsAsync(getRange(server.url, 10, 14), ignored)
  await t.throwsAsync(getRange(server.url, 96), ignored)
  // even when the whole object is exactly the range asked for
  await t.throwsAsync(getRange(server.url, 0, 100), ignored)
  // a read with no range sends no Range header, so a 200 is the answer
  t.deepEqual(await getRange(server.url), [...OBJECT])
})

test('getObjectRange rejects a 206 for other bytes', async (t) => {
  const server = await serve({ files: { obj: OBJECT } })
  t.teardown(server.close)
  server.setMode('wrong-content-range')
  await t.throwsAsync(getRange(server.url, 10, 14), { message: /Incorrect Content-Range/ })
  await t.throwsAsync(getRange(server.url, 96), { message: /Incorrect Content-Range/ })
  server.setMode('short')
  await t.throwsAsync(getRange(server.url, 10, 14), { message: /expected 4 bytes, received 3/ })
})

test('listObjects parses an S3 listing, whatever trailing slashes the base URL has', async (t) => {
  const contents = (key: string, size: number) =>
    `<Contents>\n<Key>${key}</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><Size>${size}</Size>\n</Contents>`
  const xml =
    `<ListBucketResult><Name>bucket</Name>${contents('repo/snapshots/a', 1)}` +
    `<Contents><Key>repo/snapshots/no-size</Key></Contents>${contents('repo/snapshots/b', 0)}</ListBucketResult>`
  const server = await serve({ files: { '': new TextEncoder().encode(xml) } })
  t.teardown(server.close)
  const createdAt = new Date('2026-01-02T03:04:05.000Z')
  for (const slashes of ['', '/', '///']) {
    t.deepEqual(await fetchStorageBackend(`${server.url}/repo${slashes}`).listObjects(null, 'snapshots/'), [
      { id: 'a', createdAt, sizeBytes: 1 },
      { id: 'b', createdAt, sizeBytes: 0 },
    ])
  }
})

// Each of these took over ten seconds when parsed with a backtracking regex.
test('long runs of slashes or unclosed tags are handled in linear time', async (t) => {
  const n = 200_000
  const listings = ['<Contents>'.repeat(n), `<Contents>${'<Key>'.repeat(n)}</Contents>`]
  for (const xml of listings) {
    const server = await serve({ files: { '': new TextEncoder().encode(xml) } })
    t.teardown(server.close)
    const start = performance.now()
    t.deepEqual(await fetchStorageBackend(`${server.url}/repo`).listObjects(null, ''), [])
    t.true(performance.now() - start < 2000)
  }
  const start = performance.now()
  fetchStorageBackend(`http://x${'/'.repeat(n)}a`)
  t.true(performance.now() - start < 2000)
})

// A sharded array is where a whole-object reply used to be read as a range: the
// shard index (the last bytes of the shard) is read with a ranged GET.
const SIDE = 64
const INNER = 32
const value = (i: number, j: number) => (i * SIDE + j) % 251

/** One 64x64 uint8 shard of four 32x32 inner chunks, index at the end, no checksum. */
function shard(): Uint8Array {
  const chunks: Uint8Array[] = []
  for (const ci of [0, 1]) {
    for (const cj of [0, 1]) {
      const chunk = new Uint8Array(INNER * INNER)
      for (let i = 0; i < INNER; i++) {
        for (let j = 0; j < INNER; j++) chunk[i * INNER + j] = value(ci * INNER + i, cj * INNER + j)
      }
      chunks.push(chunk)
    }
  }
  const index = new DataView(new ArrayBuffer(chunks.length * 16))
  chunks.forEach((_, n) => {
    index.setBigUint64(n * 16, BigInt(n * INNER * INNER), true)
    index.setBigUint64(n * 16 + 8, BigInt(INNER * INNER), true)
  })
  const out = new Uint8Array(SIDE * SIDE + index.byteLength)
  chunks.forEach((chunk, n) => out.set(chunk, n * INNER * INNER))
  out.set(new Uint8Array(index.buffer), SIDE * SIDE)
  return out
}

// Writing the repository needs filesystem storage, which only the napi build has.
const napiOnly = wasmBindgen ? test.skip : test

napiOnly('reads a sharded array, and fails clearly when the server ignores Range', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'icechunk-fetch-storage-'))
  t.teardown(() => rm(root, { recursive: true, force: true }))

  const writer = await Repository.create(await Storage.newLocalFilesystem(root))
  const session = await writer.writableSession('main')
  const enc = new TextEncoder()
  await session.store.set('zarr.json', enc.encode(JSON.stringify({ zarr_format: 3, node_type: 'group' })))
  await session.store.set(
    'a/zarr.json',
    enc.encode(
      JSON.stringify({
        zarr_format: 3,
        node_type: 'array',
        shape: [SIDE, SIDE],
        data_type: 'uint8',
        chunk_grid: { name: 'regular', configuration: { chunk_shape: [SIDE, SIDE] } },
        chunk_key_encoding: { name: 'default', configuration: { separator: '/' } },
        fill_value: 0,
        codecs: [
          {
            name: 'sharding_indexed',
            configuration: {
              chunk_shape: [INNER, INNER],
              codecs: [{ name: 'bytes' }],
              index_codecs: [{ name: 'bytes', configuration: { endian: 'little' } }],
              index_location: 'end',
            },
          },
        ],
      }),
    ),
  )
  await session.store.set('a/c/0/0', shard())
  await session.commit('sharded array')

  const server = await serve({ root })
  t.teardown(server.close)
  const read = async (mode: RangeMode) => {
    server.setMode(mode)
    const repo = await Repository.open(Storage.newCustom(fetchStorageBackend(server.url)))
    const reader = await repo.readonlySession({ branch: 'main' })
    const arr = await zarr.open(zarr.root(reader.store).resolve('/a'), { kind: 'array' })
    // The inner chunk at (1, 0): its own ranged read, after the index's
    const { data } = await zarr.get(arr, [zarr.slice(INNER, INNER + 2), zarr.slice(0, 3)])
    return [...(data as Uint8Array)]
  }
  for (const mode of ['honor', 'hide-content-range'] as const) {
    t.deepEqual(
      await read(mode),
      [
        value(INNER, 0),
        value(INNER, 1),
        value(INNER, 2),
        value(INNER + 1, 0),
        value(INNER + 1, 1),
        value(INNER + 1, 2),
      ],
      mode,
    )
  }
  // Before, the whole shard was read as its index, and the read failed with
  // "byte range Bounded(...) is out of bounds for chunk of length 4160"
  await t.throwsAsync(read('ignore'), { message: /requires HTTP 206, received 200/ })
})
