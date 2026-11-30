// `@earthmover/icechunk/web/init`: the browser build (see web.mjs) without
// loading its .wasm on import. Call `init()` or `initSync()` once, before
// using anything else; until then every class throws. For bundlers that do not
// copy the .wasm next to the module (esbuild), service workers (no top-level
// await), server-side rendering, and strict CSP setups. The package exports the
// .wasm as `@earthmover/icechunk/web/icechunk_js_bg.wasm`: pass its URL from a
// bundler (`import wasmUrl from '...icechunk_js_bg.wasm?url'` in Vite) to
// `init({ module_or_path: wasmUrl })`, or in Node.js pass
// `readFileSync(new URL(import.meta.resolve('...icechunk_js_bg.wasm')))` to
// `initSync({ module })`.
import init, {
  CompressionAlgorithm,
  Diff,
  initSync,
  Repository,
  Session,
  Storage,
  Store,
  UpdatedChunks,
} from './wasm-bindgen/web/icechunk_js.js'
import { fetchStorageBackend } from './fetch-storage-backend.mjs'

// wasm-bindgen can't declare it; `next` and `return` come from Rust
UpdatedChunks.prototype[Symbol.asyncIterator] = function () {
  return this
}

export { init, initSync }
export { CompressionAlgorithm, Diff, Repository, Session, Storage, Store, UpdatedChunks }
// the napi loader exports these names too
export {
  Diff as JsDiff,
  Repository as JsRepository,
  Session as JsSession,
  Storage as JsStorage,
  Store as JsStore,
  UpdatedChunks as JsUpdatedChunks,
}
export const __napiBindingTarget = 'wasm32-unknown-unknown'

/**
 * Read-only fetch storage for this build; see `@earthmover/icechunk/fetch-storage`.
 * @param {string} baseUrl - Base URL of the icechunk repository (no trailing slash)
 */
export function createFetchStorage(baseUrl) {
  return Storage.newCustom(fetchStorageBackend(baseUrl))
}

export { createHttpVirtualChunkFetcher } from './http-virtual-chunks.mjs'
