/**
 * `s` without its trailing slashes. Not `/\/+$/`, which is quadratic in a run
 * of slashes that something else follows.
 */
function trimTrailingSlashes(s) {
  let end = s.length
  while (end > 0 && s[end - 1] === '/') end--
  return s.slice(0, end)
}

/**
 * The contents of each `<tag>...</tag>` in `xml`, in order. Not a lazy regex,
 * which is quadratic in the number of unclosed tags.
 */
function* elements(xml, tag) {
  const open = `<${tag}>`
  const close = `</${tag}>`
  let pos = 0
  while (true) {
    const start = xml.indexOf(open, pos)
    if (start === -1) return
    const end = xml.indexOf(close, start + open.length)
    if (end === -1) return
    yield xml.slice(start + open.length, end)
    pos = end + close.length
  }
}

/** The contents of the first `<tag>` in `xml`, or undefined. */
function firstElement(xml, tag) {
  return elements(xml, tag).next().value
}

/**
 * The callbacks of the read-only fetch storage, for `Storage.newCustom`.
 *
 * Kept apart from any `Storage` class so each build (napi in
 * `fetch-storage.mjs`, wasm-bindgen in `web.mjs`) wraps them with its own:
 * one build's `Repository` rejects the other's `Storage`.
 *
 * @param {string} baseUrl - Base URL of the icechunk repository (no trailing slash)
 */
export function fetchStorageBackend(baseUrl) {
  const base = trimTrailingSlashes(baseUrl)

  function throwForStatus(resp, url) {
    if (resp.ok) return
    if (resp.status === 404) {
      throw new Error(`ObjectNotFound: ${url}`)
    }
    throw new Error(`HTTP ${resp.status}: ${url}`)
  }

  /**
   * The bytes `[rangeStart, rangeEnd)` of a response to a ranged GET
   * (`rangeEnd` null: to the end of the object), with the checks the
   * virtual-chunk fetcher (`http-virtual-chunks.mjs`) makes.
   *
   * It must be a 206: a 200 is the whole object, from a server or proxy that
   * ignored `Range`. The 206 must be the requested range: its `Content-Range`
   * when the server exposes it (cross-origin servers often don't), and its
   * length when the range is bounded. Every range icechunk asks for is exact
   * (sizes come from its own metadata), so a short or long response means the
   * bytes are not the ones asked for.
   */
  async function rangeFromResponse(resp, url, rangeStart, rangeEnd) {
    const wanted = rangeEnd == null ? `${rangeStart}-` : `${rangeStart}-${rangeEnd - 1}`
    if (resp.status !== 206) {
      await resp.body?.cancel()
      const why = resp.status === 200 ? ': the server ignored the Range header and sent the whole object' : ''
      throw new Error(`Range request for bytes ${wanted} of ${url} requires HTTP 206, received ${resp.status}${why}`)
    }
    let end = rangeEnd == null ? null : rangeEnd - 1
    const contentRange = resp.headers.get('Content-Range')
    if (contentRange !== null) {
      const match = /^bytes (\d+)-(\d+)\/(\d+|\*)$/.exec(contentRange)
      if (!match || Number(match[1]) !== rangeStart || (end !== null && Number(match[2]) !== end)) {
        await resp.body?.cancel()
        throw new Error(`Incorrect Content-Range ${JSON.stringify(contentRange)} for bytes ${wanted} of ${url}`)
      }
      end = Number(match[2])
    }
    const data = new Uint8Array(await resp.arrayBuffer())
    if (end !== null && data.byteLength !== end - rangeStart + 1) {
      throw new Error(
        `Incorrect response length for bytes ${wanted} of ${url}: ` +
          `expected ${end - rangeStart + 1} bytes, received ${data.byteLength}`,
      )
    }
    return data
  }

  return {
    canWrite: async (_err) => false,

    getObjectRange: async (_err, { path, rangeStart, rangeEnd }) => {
      const url = `${base}/${path}`
      const headers = {}

      if (rangeStart != null && rangeEnd != null) {
        headers['Range'] = `bytes=${rangeStart}-${rangeEnd - 1}`
      } else if (rangeStart != null) {
        headers['Range'] = `bytes=${rangeStart}-`
      }

      const resp = await fetch(url, { headers })
      throwForStatus(resp, url)

      const data =
        rangeStart != null
          ? await rangeFromResponse(resp, url, rangeStart, rangeEnd)
          : new Uint8Array(await resp.arrayBuffer())
      const etag = resp.headers.get('etag') ?? undefined
      return { data, version: { etag } }
    },

    putObject: async () => {
      throw new Error('Read-only storage: putObject not supported')
    },

    copyObject: async () => {
      throw new Error('Read-only storage: copyObject not supported')
    },

    listObjects: async (_err, prefix) => {
      // S3-style XML listing
      const url = new URL(base)
      const keyPrefix = url.pathname.replace(/^\//, '') + '/' + prefix
      const listUrl = `${url.origin}/?list-type=2&prefix=${encodeURIComponent(keyPrefix)}`

      const resp = await fetch(listUrl)
      throwForStatus(resp, listUrl)

      const xml = await resp.text()
      const results = []
      for (const block of elements(xml, 'Contents')) {
        const key = firstElement(block, 'Key')
        const lastModified = firstElement(block, 'LastModified')
        const size = firstElement(block, 'Size')
        if (key && lastModified && size) {
          const id = key.startsWith(keyPrefix) ? key.slice(keyPrefix.length) : key
          results.push({
            id,
            createdAt: new Date(lastModified),
            sizeBytes: Number(size),
          })
        }
      }

      return results
    },

    deleteBatch: async () => {
      throw new Error('Read-only storage: deleteBatch not supported')
    },

    getObjectLastModified: async (_err, path) => {
      const url = `${base}/${path}`
      const resp = await fetch(url, { method: 'HEAD' })
      throwForStatus(resp, url)
      const lastModified = resp.headers.get('last-modified')
      if (!lastModified) {
        throw new Error(`No Last-Modified header: ${url}`)
      }
      return new Date(lastModified)
    },

    getObjectConditional: async (_err, { path, previousVersion }) => {
      const url = `${base}/${path}`
      const headers = {}

      if (previousVersion?.etag) {
        headers['If-None-Match'] = previousVersion.etag
      }

      const resp = await fetch(url, { headers })

      if (resp.status === 304) {
        return { kind: 'on_latest_version' }
      }

      throwForStatus(resp, url)

      const data = new Uint8Array(await resp.arrayBuffer())
      const etag = resp.headers.get('etag') ?? undefined
      return { kind: 'modified', data, newVersion: { etag } }
    },
  }
}
