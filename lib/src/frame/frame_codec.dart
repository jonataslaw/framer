import 'dart:typed_data';

import 'frame_borrowed_view.dart';
import '../buffer/ring_buffer.dart';

/// Stateful framing codec for bytes in a [RingBuffer].
///
/// Contract for [tryDecode]:
/// - Return a decoded frame if complete, consuming exactly its bytes.
/// - Return `null` if incomplete. You may still consume bytes into internal
///   state (spill/drain) to guarantee progress when buffers are full.
/// - Throw [FormatException] for malformed streams, or [StateError] for
///   configuration/contract violations.
///
/// Codecs may be stateful and must not be shared across streams.
abstract interface class FrameCodec<T> {
  /// Returns a decoded frame if complete, or `null` if incomplete.
  T? tryDecode(RingBuffer rb);

  /// True if the codec has internally buffered bytes/state for an incomplete
  /// frame.
  bool get hasPending;
}

/// Optional interface for codecs that can provide a zero-copy (borrowed) view
/// over decoded frame bytes.
///
/// This is intended for extremely high-throughput use cases where the consumer
/// processes frames synchronously and does not retain them.
///
/// Drivers that support borrowed views expose them via `FrameBorrowedView` and
/// document the lifetime constraints.
abstract interface class BorrowedBytesCodec implements FrameCodec<Uint8List> {
  /// Returns a decoded frame as a potentially-borrowed view, or `null` if the
  /// frame is incomplete.
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb);
}

/// Opt-in mixin for codecs that can flush a final frame at EOF.
///
/// Protocols where EOF is a legitimate terminator (e.g., JSON Lines without
/// a trailing delimiter, log files) should mix this in and implement
/// [tryFinalize] to emit a final frame from buffered state.
///
/// Drivers call [tryFinalize] repeatedly at EOF until it returns `null`,
/// then check for trailing bytes. Codecs that do not mix this in are
/// unaffected — EOF with pending state is treated as truncation.
mixin FinalizableCodec<T> implements FrameCodec<T> {
  /// Called at EOF to flush a final frame or validate remaining state.
  ///
  /// Return a frame if one can be produced from buffered state, or `null`
  /// when finalization is complete.
  T? tryFinalize(RingBuffer rb);
}
