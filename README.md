# fractic-aws-s3

A wrapper over the AWS S3 SDK. `S3Util` works on one bucket: it reads and
writes objects as strings or serde values, uploads files, lists keys and
signs download URLs.

## Use

```rust,no_run
use fractic_aws_s3::S3Util;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Profile {
    name: String,
}

# async fn example(ctx: &dyn fractic_aws_s3::S3CtxView) -> Result<(), fractic_server_error::ServerError> {
let s3 = S3Util::new(ctx, "my-bucket").await?;

let profile = Profile { name: "Ada".into() };
s3.put_serializable("profiles/ada.json".into(), profile).await?;
let profile: Profile = s3.get_serializable("profiles/ada.json".into()).await?;
# Ok(())
# }
```

`ctx` is the application's context (see "Context"). A serde value is stored
as JSON. Reading a key that does not exist fails with `S3NotFound`, and
`get_serializable_if_exists` returns `None` instead.

### Context

`S3Util::new` takes the context as a `&dyn S3CtxView`. The view needs one
environment variable, `S3_REGION`: the AWS region of the buckets. A context
declared with `define_ctx!` from `fractic-context` declares the variable and
lists the view:

```rust,no_run
use fractic_aws_s3::S3Util;
use fractic_context::define_ctx;

define_ctx!(
    name: Ctx,
    env {
        S3_REGION: String,
    },
    secrets {},
    deps {},
    views {
        fractic_aws_s3::S3CtxView,
    }
);

# async fn example() -> Result<(), fractic_server_error::ServerError> {
let ctx = Ctx::init().await?;
let s3 = S3Util::new(&*ctx, "my-bucket").await?;
# Ok(())
# }
```

`Ctx::init` reads the variable from the environment. The SDK client is built
on first use, with the credentials of the default AWS provider chain, and
every `S3Util` built from one context shares it.

`S3Backend` is the seam between the util and the SDK, which a test swaps: in
the test builds of the crate that declares the context,
`ctx.override_s3_backend(..)` takes an `Arc` of another implementation to use
in place of the SDK client.

## Status

Beta. The interface is the crate root: every public name is imported as
`fractic_aws_s3::<Name>`. It can still change between versions.
