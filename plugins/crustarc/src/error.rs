use thiserror::Error;

/// Typed errors returned by `crustarc`.
#[derive(Debug, Error)]
pub enum CrustArcError {
    /// B2000 ECDSA signature verification modes (`warn`/`warning`/`skip`) are deferred post-v0.1.
    #[error(
        "unsupported -Cs signature mode '{mode}': B2000 ECDSA verification is deferred post-v0.1 (only 'ignore' is supported)"
    )]
    UnsupportedSignatureCheck { mode: String },

    /// Invalid CLI flag or argument.
    #[error("invalid CLI argument: {0}")]
    InvalidArgument(String),

    /// Invalid archive path template or specifier.
    #[error("invalid archive path template: {0}")]
    InvalidTemplate(String),

    /// Configuration validation or TOML deserialization error.
    #[error("configuration error: {0}")]
    Config(String),

    /// CrustComP Plugin SDK failure (boxed to keep `Result<_, CrustArcError>` compact).
    #[error("plugin SDK error: {0}")]
    PluginSdk(#[source] Box<crust_plugin_sdk::PluginSdkError>),

    /// RecordStream transport or State File failure.
    #[error("record stream error: {0}")]
    RecordStream(#[from] crust_recordstream::RecordStreamError),

    /// miniSEED header/record error.
    #[error("miniSEED error: {0}")]
    Mseed(#[from] crust_mseed::MseedError),

    /// SeedLink protocol codec error.
    #[error("SeedLink protocol error: {0}")]
    Proto(#[from] crust_slink_proto::ProtoError),

    /// A stop ran out of [`crate::archive::STOP_SYNC_BUDGET`] before every archive file was synced.
    #[error("stop sync budget exceeded: {unsynced} archive files left unsynced")]
    StopBudgetExceeded { unsynced: usize },

    /// Filesystem or OS I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<crust_plugin_sdk::PluginSdkError> for CrustArcError {
    fn from(err: crust_plugin_sdk::PluginSdkError) -> Self {
        Self::PluginSdk(Box::new(err))
    }
}
