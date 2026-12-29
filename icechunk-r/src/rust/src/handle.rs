//! Typed handles behind R external pointers.
//!
//! An R object never owns a raw icechunk value. It owns an external pointer to a `Handle<T>`,
//! where `T` is cheap to clone (an `Arc` or a struct of `Arc`s). A call clones `T` out of the
//! handle and works with the clone, so `close()` (which drops the handle's copy) never
//! invalidates work in progress, and children keep their parents alive through their own
//! `Arc`s. A closed handle, or one whose pointer was nulled by `saveRDS()`/`readRDS()`,
//! produces an `icechunk_closed_handle_error`.

use extendr_api::prelude::*;

use crate::error::{Class, IcError, IcResult};

pub struct Handle<T> {
    inner: Option<T>,
}

pub trait HandleKind: Clone + 'static {
    const NAME: &'static str;
}

pub fn new_handle<T: HandleKind>(value: T) -> Robj {
    let mut ptr = ExternalPtr::new(Handle { inner: Some(value) });
    // Setting an attribute on a freshly made external pointer cannot fail.
    let _ = ptr.set_attrib("icechunk_handle", T::NAME);
    ptr.into()
}

fn closed<T: HandleKind>() -> IcError {
    IcError::new(
        Class::ClosedHandle,
        "closed-handle",
        format!(
            "this {} has been closed (or was restored from a saved R session)",
            T::NAME
        ),
    )
}

/// A pointer nulled by `saveRDS()`/`readRDS()` counts as closed; anything else that is not
/// a handle of type `T` is a usage error.
fn not_a_handle<T: HandleKind>(err: Error) -> IcError {
    match err {
        Error::ExpectedExternalNonNullPtr(_) => closed::<T>(),
        _ => IcError::invalid_input(
            "invalid-argument",
            format!("expected an icechunk {} handle", T::NAME),
        ),
    }
}

pub fn get<T: HandleKind>(x: &Robj) -> IcResult<T> {
    let ptr: &ExternalPtr<Handle<T>> = x.try_into().map_err(not_a_handle::<T>)?;
    ptr.inner.clone().ok_or_else(closed::<T>)
}

pub fn close<T: HandleKind>(x: &Robj) -> IcResult<()> {
    let mut x = x.clone();
    match <&mut ExternalPtr<Handle<T>>>::try_from(&mut x) {
        Ok(ptr) => {
            ptr.inner = None;
            Ok(())
        }
        Err(err) => {
            let err = not_a_handle::<T>(err);
            // already closed, or restored from a saved session: nothing to release
            if err.class() == Class::ClosedHandle { Ok(()) } else { Err(err) }
        }
    }
}

pub fn is_open<T: HandleKind>(x: &Robj) -> bool {
    get::<T>(x).is_ok()
}
