use duckdb_session_wrapper::{ConnectionOptions, ExtensionSpec};

pub fn options() -> ConnectionOptions {
    ConnectionOptions::default().with_extension(ExtensionSpec::load_only("duck_schema"))
}
