# fractic-aws-s3

Wrapper over the AWS S3 SDK: `S3Util` (typed get / put of strings and
objects, uploads, presigned URLs), `S3CtxView`, typed errors.

- `src/hdr/mod.rs` is the public interface: it lists every name a client can
  import, and `lib.rs` re-exports it at the crate root. Code can move behind
  it freely; a name added, renamed or removed there changes the interface.
- `README.md` is also the crate's rustdoc front page, and its examples run
  as doctests.
- `S3Backend` in `src/util/backend.rs` is the only code that calls the SDK,
  and the part a test replaces. Keep it as close to `aws_sdk_s3::Client` as
  possible; logic goes in `S3Util`.
