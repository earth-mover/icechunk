//! `Debug` output that hides secrets.
//!
//! Types with secrets must not derive `Debug`: errors, logs and reprs use it. Their
//! `Debug` implementations destructure `self` without `..`, so a new field doesn't
//! compile until somebody decides how to show it.

use std::fmt;

/// Takes the place of a secret.
pub struct Redacted;

impl fmt::Debug for Redacted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("****")
    }
}

/// Takes the place of a map with secret values. It shows only the keys.
pub struct RedactedValues<I>(pub I);

impl<I> fmt::Debug for RedactedValues<I>
where
    I: Iterator<Item: fmt::Debug> + Clone,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.0.clone().map(|key| (key, Redacted))).finish()
    }
}

/// Shows the names of HTTP headers.
pub fn redacted_headers(headers: &[(String, String)]) -> impl fmt::Debug + '_ {
    RedactedValues(headers.iter().map(|(name, _)| name))
}
