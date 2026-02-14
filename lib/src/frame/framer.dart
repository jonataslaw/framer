import 'dart:typed_data';

import 'frame_codec.dart';
import '../errors/framer_exceptions.dart';
import '../buffer/ring_buffer.dart';

/// Incremental framing driver over a [RingBuffer].
///
/// This is the "hot path" API: you push bytes in, and receive 0..N frames
/// synchronously via [onFrame].
///
/// Compared to `Stream.decodeFrames`, this avoids `async*`/`yield` overhead and
/// is useful when you already have a push-based input source.
final class Framer<T> {
  Framer(
    this.codec, {
    int capacity = 64 * 1024,
  }) : _rb = RingBuffer(capacity);

  final FrameCodec<T> codec;
  final RingBuffer _rb;

  RingBuffer get buffer => _rb;

  int get capacity => _rb.capacity;
  int get length => _rb.length;

  /// Add a chunk of bytes, decoding any complete frames.
  ///
  /// Throws [StateError] if the codec stalls with a full buffer.
  void add(List<int> chunk, void Function(T frame) onFrame) {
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
  /// - Drains all remaining complete frames via [tryDecode].
  /// - If the codec mixes in [FinalizableCodec], calls [tryFinalize]
  ///   repeatedly to flush any final frame.
  /// - If trailing bytes remain and [allowTrailingBytesAtEof] is `false`, throws
  ///   [FormatException].
  void close(
    void Function(T frame) onFrame, {
    bool allowTrailingBytesAtEof = false,
  }) {
    _drain(onFrame);

    // Let the codec finalize (emit trailing frame at EOF).
    final c = codec;
    if (c is FinalizableCodec<T>) {
      while (true) {
        final frame = c.tryFinalize(_rb);
        if (frame == null) break;
        onFrame(frame);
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

  void _drain(void Function(T frame) onFrame) {
    while (true) {
      final before = _rb.length;
      final frame = codec.tryDecode(_rb);
      if (frame == null) {
        if (_rb.isFull && _rb.length == before) {
          _throwStall();
        }
        return;
      }
      onFrame(frame);
    }
  }

  void _decodeOneOrThrow(void Function(T frame) onFrame) {
    final before = _rb.length;
    final frame = codec.tryDecode(_rb);
    if (frame != null) {
      onFrame(frame);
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
