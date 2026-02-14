import 'dart:async';

import 'frame_codec.dart';
import '../stream/stream_extensions.dart';

/// A `StreamTransformer` that decodes frames from `Stream<List<int>>`.
///
/// This is the idiomatic integration surface for Dart stream pipelines:
///
/// ```dart
/// final messages = bytes.transform(
///   FramerTransformer(() => ContentLengthCodec()),
/// );
/// ```
///
/// The [codecFactory] is invoked once per subscription to prevent accidental
/// codec reuse across streams.
final class FramerTransformer<T> extends StreamTransformerBase<List<int>, T> {
  FramerTransformer(
    this.codecFactory, {
    this.capacity = 64 * 1024,
    this.allowTrailingBytesAtEof = false,
    this.sync = false,
  });

  /// Creates a transformer that uses a single codec instance.
  ///
  /// Prefer [FramerTransformer.new] unless you are certain the transformer will
  /// only ever be bound once.
  FramerTransformer.single(
    FrameCodec<T> codec, {
    int capacity = 64 * 1024,
    bool allowTrailingBytesAtEof = false,
    bool sync = false,
  }) : this(
          () => codec,
          capacity: capacity,
          allowTrailingBytesAtEof: allowTrailingBytesAtEof,
          sync: sync,
        );

  /// Creates a fresh codec instance per subscription.
  final FrameCodec<T> Function() codecFactory;

  /// Ring buffer capacity (see `Stream.decodeFrames*`).
  final int capacity;

  /// Whether to allow trailing bytes at EOF (see `Stream.decodeFrames*`).
  final bool allowTrailingBytesAtEof;

  /// Whether the output controller may invoke listeners synchronously.
  final bool sync;

  @override
  Stream<T> bind(Stream<List<int>> stream) {
    // Delegate to the proven fast-path driver.
    return stream.decodeFramesPush(
      codecFactory(),
      capacity: capacity,
      allowTrailingBytesAtEof: allowTrailingBytesAtEof,
      sync: sync,
    );
  }
}
