// `@earthmover/icechunk/web`: the same API as the default entry point, minus
// the native-only storage backends. The native-only `Store.setVirtualRef(s)`
// and `Session.allVirtualChunkLocations` stay declared and throw if called.
import type { Storage as NapiStorage } from './index'

export * from './index'

/** The `Storage` factories that only the native build has. */
export type NativeOnlyStorage =
  | 'newLocalFilesystem'
  | 'newS3'
  | 'newR2'
  | 'newTigris'
  | 'newS3ObjectStore'
  | 'newGcs'
  | 'newAzureBlob'
  | 'newHttp'
  | 'newS3WithRefreshableCredentials'
  | 'newR2WithRefreshableCredentials'
  | 'newTigrisWithRefreshableCredentials'
  | 'newS3ObjectStoreWithRefreshableCredentials'
  | 'newGcsWithRefreshableCredentials'
// abstract: `instanceof` and `InstanceType` work, `new Storage()` does not
export declare const Storage: Omit<typeof NapiStorage, NativeOnlyStorage> & (abstract new () => NapiStorage)
export type Storage = NapiStorage
export declare const __napiBindingTarget: 'wasm32-unknown-unknown'
export { createFetchStorage } from './fetch-storage'
export { createHttpVirtualChunkFetcher } from './http-virtual-chunks'
