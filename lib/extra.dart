/// Extra / advanced helpers.
///
/// This entrypoint contains non-default APIs that are useful in high-throughput
/// systems (e.g. buffer pooling). These APIs are designed to be safe-by-default
/// but require explicit ownership decisions (e.g. release vs retain).
///
/// - Keeping a `PooledBytes` lease is safe (owned bytes).
/// - Calling `release()` enables reuse; use-after-release fails fast.
library;

export 'src/buffer/buffer_pool.dart' show BufferPool, SimpleBufferPool;
export 'src/buffer/pooled_bytes.dart' show PooledBytes;
export 'src/stream/stream_extensions.dart' show ExtraFramingX;
