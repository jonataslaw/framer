/// Unsafe / advanced APIs.
///
/// Import this entrypoint only if you understand the lifetime rules.
///
/// - Borrowed frame views may reference internal buffers owned by a driver.
/// - Borrowed views are only valid during the callback that receives them.
/// - If you need to retain bytes, copy via `toOwnedBytes()` inside the callback.
/// - The library can fail-fast when you use the `FrameBorrowedView` object
///   outside the callback, but it cannot reliably detect retention of derived
///   `Uint8List` views.
library;

export 'src/frame/frame_borrowed_view.dart' show FrameBorrowedView;
export 'src/frame/frame_codec.dart' show BorrowedBytesCodec;
export 'src/frame/framer_borrowed.dart' show FramerBorrowedBytes;
export 'src/stream/stream_extensions.dart' show UnsafeFramingX;
