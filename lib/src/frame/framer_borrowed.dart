import 'dart:typed_data';

import 'frame_borrowed_view.dart';
import 'frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';

/// Incremental framing driver that delivers frames as [FrameBorrowedView].
///
/// This is an opt-in, high-throughput API intended for synchronous consumers.
/// It may return borrowed views into the internal [RingBuffer].
///
/// If you need safe, storable frames, use [Framer] or `Stream.decodeFrames*`
/// which yield owned copies.
final class FramerBorrowedBytes {
  FramerBorrowedBytes(
    this.codec, {
    int capacity = 64 * 1024,
  }) : _rb = RingBuffer(capacity);

  final BorrowedBytesCodec codec;
  final RingBuffer _rb;

  RingBuffer get buffer => _rb;

  int get capacity => _rb.capacity;
  int get length => _rb.length;

  /// Add a chunk of bytes, decoding any complete frames.
  ///
  /// Throws [StateError] if the codec stalls with a full buffer.
  void add(List<int> chunk, void Function(FrameBorrowedView frame) onFrame) {
    final Uint8List bytes =
        chunk is Uint8List ? chunk : Uint8List.fromList(chunk);
    var off = 0;

    while (off < bytes.length) {
      final wrote = _rb.write(bytes, off, bytes.length - off);
      if (wrote != 0) {
        off += wrote;
      } else {
        _decodeOneOrThrow(onFrame);
      }

      _drain(onFrame);
    }
  }

  /// Finish decoding at EOF.
  ///
  /// - Drains all remaining complete frames via [tryDecodeBorrowed].
  /// - If the codec mixes in [FinalizableCodec], calls [tryFinalize]
  ///   repeatedly to flush any final frame (wrapped as owned views).
  /// - If trailing bytes remain and [allowTrailingBytesAtEof] is `false`, throws
  ///   [FormatException].
  void close(
    void Function(FrameBorrowedView frame) onFrame, {
    bool allowTrailingBytesAtEof = false,
  }) {
    _drain(onFrame);

    // Let the codec finalize (emit trailing frame at EOF).
    if (codec is FinalizableCodec<Uint8List>) {
      final c = codec as FinalizableCodec<Uint8List>;
      while (true) {
        final bytes = c.tryFinalize(_rb);
        if (bytes == null) break;
        onFrame(FrameBorrowedView.owned(bytes));
      }
    }

    if (!allowTrailingBytesAtEof && (_rb.length != 0 || codec.hasPending)) {
      final pendingNote = codec.hasPending ? ' (codec has pending state)' : '';
      throw FormatException(
        'Truncated frame at EOF: ${_rb.length} trailing bytes buffered'
        '$pendingNote.',
      );
    }
  }

  void _drain(void Function(FrameBorrowedView frame) onFrame) {
    while (true) {
      final before = _rb.length;
      final frame = codec.tryDecodeBorrowed(_rb);
      if (frame == null) {
        if (_rb.isFull && _rb.length == before) {
          _throwStall();
        }
        return;
      }
      try {
        onFrame(frame);
      } finally {
        invalidateBorrowedView(frame);
      }
    }
  }

  void _decodeOneOrThrow(void Function(FrameBorrowedView frame) onFrame) {
    final before = _rb.length;
    final frame = codec.tryDecodeBorrowed(_rb);
    if (frame != null) {
      try {
        onFrame(frame);
      } finally {
        invalidateBorrowedView(frame);
      }
      return;
    }

    if (_rb.isFull && _rb.length == before) {
      _throwStall();
    }
  }

  Never _throwStall() {
    throw CodecStalledError();
  }
}
