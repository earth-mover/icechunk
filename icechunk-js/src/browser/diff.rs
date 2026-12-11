use std::sync::Arc;

use js_sys::Promise;
use serde::Serialize;
use wasm_bindgen::prelude::*;

use super::{JsResult, js_error, spawn, to_js};
use crate::diff::{JsDiff, JsUpdatedChunks};

/// What `UpdatedChunks.next` resolves to: `value` is `undefined` once `done`.
#[derive(Serialize)]
struct IteratorResult {
    value: Option<Vec<u32>>,
    done: bool,
}

#[wasm_bindgen(js_class = Diff)]
impl JsDiff {
    #[wasm_bindgen(getter, js_name = newGroups)]
    pub fn new_groups(&self) -> JsResult<JsValue> {
        to_js(&self.0.new_groups)
    }

    #[wasm_bindgen(getter, js_name = newArrays)]
    pub fn new_arrays(&self) -> JsResult<JsValue> {
        to_js(&self.0.new_arrays)
    }

    #[wasm_bindgen(getter, js_name = deletedGroups)]
    pub fn deleted_groups(&self) -> JsResult<JsValue> {
        to_js(&self.0.deleted_groups)
    }

    #[wasm_bindgen(getter, js_name = deletedArrays)]
    pub fn deleted_arrays(&self) -> JsResult<JsValue> {
        to_js(&self.0.deleted_arrays)
    }

    #[wasm_bindgen(getter, js_name = updatedGroups)]
    pub fn updated_groups(&self) -> JsResult<JsValue> {
        to_js(&self.0.updated_groups)
    }

    #[wasm_bindgen(getter, js_name = updatedArrays)]
    pub fn updated_arrays(&self) -> JsResult<JsValue> {
        to_js(&self.0.updated_arrays)
    }

    #[wasm_bindgen(getter, js_name = arraysWithUpdatedChunks)]
    pub fn arrays_with_updated_chunks(&self) -> JsResult<JsValue> {
        to_js(&self.0.arrays_with_updated_chunks)
    }

    #[wasm_bindgen(getter, js_name = movedNodes)]
    pub fn moved_nodes(&self) -> JsResult<JsValue> {
        to_js(&self.0.moved_nodes)
    }

    #[wasm_bindgen(js_name = updatedChunksOf)]
    pub fn updated_chunks_of(&self, path: String) -> JsResult<JsUpdatedChunks> {
        Ok(JsUpdatedChunks::new(self.0.chunks_of(&path).map_err(js_error)?))
    }

    #[wasm_bindgen(js_name = updatedChunks)]
    pub fn updated_chunks(&self) -> Promise {
        let diff = Arc::clone(&self.0);
        spawn(async move { to_js(diff.all_chunks().await.map_err(js_error)?) })
    }
}

// `web-init.mjs` gives the class its `[Symbol.asyncIterator]`, which wasm-bindgen
// can't declare.
#[wasm_bindgen(js_class = UpdatedChunks)]
impl JsUpdatedChunks {
    pub fn next(&self) -> Promise {
        let coords = Arc::clone(&self.0);
        spawn(async move {
            let value = JsUpdatedChunks::next_coords(coords).await.map_err(js_error)?;
            to_js(&IteratorResult { done: value.is_none(), value })
        })
    }

    /// Ends the iteration: `break` out of `for await`.
    #[wasm_bindgen(js_name = return)]
    pub fn finish_iteration(&self) -> Promise {
        let coords = Arc::clone(&self.0);
        spawn(async move {
            JsUpdatedChunks::finish(coords).await;
            to_js(&IteratorResult { value: None, done: true })
        })
    }
}
