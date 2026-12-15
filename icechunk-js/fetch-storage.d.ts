import type { Storage } from '@earthmover/icechunk'

/**
 * Create a read-only storage backend that fetches objects over HTTP.
 *
 * Works with any publicly readable icechunk repository served over HTTP(S).
 * Requests are unauthenticated: for a private bucket, implement the storage with
 * `Storage.newCustom` (see "Private buckets" in the icechunk-js docs).
 * S3 XML listing is used only for repositories written by Icechunk 1.
 *
 * @param baseUrl - Base URL of the icechunk repository (no trailing slash)
 *
 * @example
 * ```ts
 * import { Repository } from '@earthmover/icechunk'
 * import { createFetchStorage } from '@earthmover/icechunk/fetch-storage'
 *
 * const storage = createFetchStorage('https://my-bucket.s3.us-west-2.amazonaws.com/path/to/repo.icechunk')
 * const repo = await Repository.open(storage)
 * ```
 */
export declare function createFetchStorage(baseUrl: string): Storage
