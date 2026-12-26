//! The Zarr key/value interface over a session.

use bytes::Bytes;
use extendr_api::prelude::*;
use futures::TryStreamExt as _;
use icechunk::{Store, format::ByteRange};

use crate::{
    error::{IcError, IcResult, guard, is_invalid_key, is_key_not_found},
    handle::{self, HandleKind},
    runtime::{block_on, block_on_to_completion},
    session::SessionHandle,
};

#[derive(Clone)]
pub struct StoreHandle {
    pub store: Store,
    pub _session: SessionHandle,
}

impl HandleKind for StoreHandle {
    const NAME: &'static str = "store";
}

fn store(x: &Robj) -> IcResult<Store> {
    Ok(handle::get::<StoreHandle>(x)?.store)
}

fn as_u64(what: &str, v: f64) -> IcResult<u64> {
    if v.is_finite() && v >= 0.0 && v.fract() == 0.0 && v <= 2f64.powi(53) {
        Ok(v as u64)
    } else {
        Err(IcError::invalid_input(
            "invalid-byte-range",
            format!("{what} must be a non-negative whole number, got {v}"),
        ))
    }
}

/// `kind` is "all", "bounded" (offset `a`, length `b`), "from" (offset `a`) or "suffix"
/// (last `a` bytes), matching `icechunk::format::ByteRange`.
pub fn byte_range(kind: &str, a: f64, b: f64) -> IcResult<ByteRange> {
    match kind {
        "all" => Ok(ByteRange::ALL),
        "bounded" => {
            let start = as_u64("offset", a)?;
            let len = as_u64("length", b)?;
            Ok(ByteRange::Bounded(start..start + len))
        }
        "from" => Ok(ByteRange::From(as_u64("offset", a)?)),
        "suffix" => Ok(ByteRange::Last(as_u64("suffix", a)?)),
        other => Err(IcError::invalid_input(
            "invalid-byte-range",
            format!("unknown byte range kind {other:?}"),
        )),
    }
}

fn raw(bytes: &Bytes) -> Robj {
    Raw::from_bytes(bytes).into()
}

/// Get a value; returns NULL for a missing key.
/// @noRd
#[extendr]
fn ic_store_get(store_ptr: Robj, key: &str, range_kind: &str, a: f64, b: f64) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let range = byte_range(range_kind, a, b)?;
        match block_on(st.get(key, &range))? {
            Ok(bytes) => Ok(raw(&bytes)),
            Err(e) if is_key_not_found(&e) => Ok(().into()),
            Err(e) => Err(e.into()),
        }
    })
}

/// Get many whole values concurrently; a list with NULL for missing keys.
/// @noRd
#[extendr]
fn ic_store_get_many(store_ptr: Robj, keys: Vec<String>) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let n = keys.len();
        let results = block_on(
            st.get_partial_values(keys.into_iter().map(|k| (k, ByteRange::ALL))),
        )??;
        let mut out: Vec<Robj> = Vec::with_capacity(n);
        for r in results {
            match r {
                Ok(bytes) => out.push(raw(&bytes)),
                Err(e) if is_key_not_found(&e) => out.push(().into()),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(List::from_values(out).into())
    })
}

#[extendr]
fn ic_store_exists(store_ptr: Robj, key: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        // icechunk reports Zarr v2 metadata keys (".zarray", ...) as NotFound errors and
        // malformed keys as InvalidKey, rather than `false`; a key that cannot exist does not
        // exist. pizzarr's `contains_item` relies on this.
        match block_on(st.exists(key))? {
            Ok(found) => Ok(found.into()),
            Err(e) if is_key_not_found(&e) || is_invalid_key(&e) => Ok(false.into()),
            Err(e) => Err(e.into()),
        }
    })
}

#[extendr]
fn ic_store_set(store_ptr: Robj, key: &str, value: Robj) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let bytes =
            value.as_raw_slice().map(Bytes::copy_from_slice).ok_or_else(|| {
                IcError::invalid_input("invalid-argument", "value must be a raw vector")
            })?;
        block_on_to_completion(st.set(key, bytes))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_store_set_if_not_exists(store_ptr: Robj, key: &str, value: Robj) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let bytes =
            value.as_raw_slice().map(Bytes::copy_from_slice).ok_or_else(|| {
                IcError::invalid_input("invalid-argument", "value must be a raw vector")
            })?;
        block_on_to_completion(st.set_if_not_exists(key, bytes))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_store_delete(store_ptr: Robj, key: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        block_on_to_completion(st.delete(key))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_store_delete_dir(store_ptr: Robj, prefix: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        block_on_to_completion(st.delete_dir(prefix))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_store_list(store_ptr: Robj) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let keys = block_on(async { st.list().await?.try_collect::<Vec<_>>().await })??;
        Ok(keys.into())
    })
}

#[extendr]
fn ic_store_list_prefix(store_ptr: Robj, prefix: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let keys = block_on(async {
            st.list_prefix(prefix).await?.try_collect::<Vec<_>>().await
        })??;
        Ok(keys.into())
    })
}

#[extendr]
fn ic_store_list_dir(store_ptr: Robj, prefix: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        let keys = block_on(async {
            st.list_dir(prefix).await?.try_collect::<Vec<_>>().await
        })??;
        Ok(keys.into())
    })
}

#[extendr]
fn ic_store_getsize(store_ptr: Robj, key: &str) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        Ok((block_on(st.getsize(key))?? as f64).into())
    })
}

#[extendr]
fn ic_store_read_only(store_ptr: Robj) -> Robj {
    guard(|| {
        let st = store(&store_ptr)?;
        Ok(block_on(st.read_only())?.into())
    })
}

#[extendr]
fn ic_store_close(store_ptr: Robj) -> Robj {
    guard(|| handle::close::<StoreHandle>(&store_ptr).map(|_| ().into()))
}

#[extendr]
fn ic_store_is_open(store_ptr: Robj) -> bool {
    handle::is_open::<StoreHandle>(&store_ptr)
}

extendr_module! {
    mod store;
    fn ic_store_get;
    fn ic_store_get_many;
    fn ic_store_exists;
    fn ic_store_set;
    fn ic_store_set_if_not_exists;
    fn ic_store_delete;
    fn ic_store_delete_dir;
    fn ic_store_list;
    fn ic_store_list_prefix;
    fn ic_store_list_dir;
    fn ic_store_getsize;
    fn ic_store_read_only;
    fn ic_store_close;
    fn ic_store_is_open;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_ranges() {
        assert_eq!(byte_range("all", 0.0, 0.0).unwrap(), ByteRange::ALL);
        assert_eq!(byte_range("bounded", 4.0, 8.0).unwrap(), ByteRange::Bounded(4..12));
        assert_eq!(byte_range("from", 3.0, 0.0).unwrap(), ByteRange::From(3));
        assert_eq!(byte_range("suffix", 5.0, 0.0).unwrap(), ByteRange::Last(5));
        assert!(byte_range("bounded", -1.0, 2.0).is_err());
        assert!(byte_range("bounded", 1.5, 2.0).is_err());
        assert!(byte_range("nope", 0.0, 0.0).is_err());
    }
}
