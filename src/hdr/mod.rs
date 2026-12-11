//! The crate's public interface. Every name a client imports is listed here
//! and reached at the crate root.

// The util.
pub use crate::util::{S3KeyGenerator, S3Util};

// The context view, with the items `define_ctx_view!` generates next to it.
pub use crate::context::*;

// The seam between the util and the AWS SDK, which a test swaps.
pub use crate::util::backend::{CtxHasS3Backend, S3Backend};

// Errors.
pub use crate::errors::{S3CalloutError, S3InvalidOperation, S3ItemParsingError, S3NotFound};
