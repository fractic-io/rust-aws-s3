# fractic-aws-s3

Wrapper over the AWS S3 SDK: `S3Util` (typed get / put of strings and
objects, uploads, presigned URLs), `S3CtxView`, typed errors.

- `src/hdr/mod.rs` is the public interface: it names every export, and
  clients import them from the crate root. `README.md` is also the rustdoc
  front page, so `cargo test` compiles its examples.
- `S3Backend` in `src/util/backend.rs` is the only code that calls the SDK,
  and the part a test replaces. Keep it as close to `aws_sdk_s3::Client` as
  possible; logic goes in `S3Util`.
