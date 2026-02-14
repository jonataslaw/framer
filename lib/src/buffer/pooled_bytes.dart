import 'dart:typed_data';

import 'buffer_pool.dart';

/// A leased byte buffer containing a decoded frame.
///
/// This is an owned buffer (not tied to the ring buffer), so it's safe to
/// store/mutate *as long as you do not call [release]*.
///
/// Call [release] when you are done to return the buffer to the pool.
final class PooledBytes {
  PooledBytes._(this._pool, this._buffer, this.length);

  final BufferPool _pool;
  Uint8List _buffer;
  bool _released = false;

  /// Number of valid bytes in [buffer].
  final int length;

  /// The underlying buffer.
  ///
  /// Only the first [length] bytes are valid.
  Uint8List get buffer {
    _ensureValid();
    return _buffer;
  }

  /// Convenience view of the first [length] bytes.
  ///
  /// Note: this allocates a typed-data view.
  Uint8List get bytesView {
    _ensureValid();
    if (length == 0) return Uint8List(0);
    if (length == _buffer.length) return _buffer;
    return Uint8List.sublistView(_buffer, 0, length);
  }

  /// Copies the frame bytes into a fresh tightly-sized `Uint8List`.
  Uint8List detach() {
    _ensureValid();
    final out = Uint8List(length);
    if (length != 0) {
      out.setRange(0, length, _buffer, 0);
    }
    return out;
  }

  /// Releases this buffer back to the pool.
  ///
  /// After calling this, accessing [buffer]/[bytesView]/[detach] throws.
  void release() {
    if (_released) {
      throw StateError('PooledBytes.release() called more than once.');
    }
    _released = true;
    final b = _buffer;
    _buffer = Uint8List(0);
    _pool.release(b);
  }

  void _ensureValid() {
    if (_released) {
      throw StateError(
        'PooledBytes was used after release(). If you need to retain the bytes, '
        'do not release, or call detach() first.',
      );
    }
  }
}

PooledBytes pooledBytesFrom(BufferPool pool, Uint8List buffer, int length) {
  if (length < 0 || length > buffer.length) {
    throw RangeError.range(length, 0, buffer.length, 'length');
  }
  return PooledBytes._(pool, buffer, length);
}
