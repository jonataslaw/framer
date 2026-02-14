import 'dart:typed_data';

/// A short-lived view over decoded frame bytes.
///
/// This type is designed for extremely high-throughput consumers that can
/// process frames synchronously and want to avoid allocating a fresh `Uint8List`
/// per frame.
///
/// ## Lifetime / safety
///
/// A [FrameBorrowedView] may reference internal buffers owned by a framing
/// driver (e.g. a `RingBuffer`). In that case, the bytes are only valid until
/// the next decode/IO step that can overwrite those buffer regions.
///
/// Do not store the view beyond the immediate callback.
/// If you need to retain bytes, call [toOwnedBytes] inside the callback.
///
/// NOTE: retaining any `Uint8List` views derived from this object (for
/// example, storing [first] or [second]) is also unsafe. Those derived views
/// are not invalidated and may observe mutated bytes later.
///
/// The fail-fast guard in this library only protects access through the
/// [FrameBorrowedView] object after the callback returns.
final class FrameBorrowedView {
  FrameBorrowedView._(
    this._buf1,
    this._off1,
    this._len1,
    this._buf2,
    this._off2,
    this._len2, {
    required this.isBorrowed,
  });

  static final Uint8List _empty = Uint8List(0);

  final Uint8List _buf1;
  final int _off1;
  final int _len1;

  final Uint8List _buf2;
  final int _off2;
  final int _len2;

  /// Whether the view references internal buffers owned by a driver.
  ///
  /// If `false`, the frame bytes are owned and safe to retain.
  final bool isBorrowed;

  bool _valid = true;

  /// Total frame length in bytes.
  int get length => _len1 + _len2;

  /// Length of the first segment.
  int get firstLength => _len1;

  /// Length of the second segment (non-zero only if the frame wraps).
  int get secondLength => _len2;

  /// Whether the frame is contiguous in memory.
  bool get isContiguous => _len2 == 0;

  /// First segment view as a `Uint8List`.
  ///
  /// Note: this allocates a typed-data view when non-empty.
  Uint8List get first {
    _ensureValid();
    final n = _len1;
    if (n == 0) return _empty;
    return Uint8List.sublistView(_buf1, _off1, _off1 + n);
  }

  /// Second segment view as a `Uint8List`.
  ///
  /// Note: this allocates a typed-data view when non-empty.
  Uint8List get second {
    _ensureValid();
    final n = _len2;
    if (n == 0) return _empty;
    return Uint8List.sublistView(_buf2, _off2, _off2 + n);
  }

  /// Constructs a borrowed view with one or two segments.
  factory FrameBorrowedView.borrowedSegments(
    Uint8List buf1,
    int off1,
    int len1, [
    Uint8List? buf2,
    int off2 = 0,
    int len2 = 0,
  ]) {
    return FrameBorrowedView._(
      buf1,
      off1,
      len1,
      buf2 ?? _empty,
      off2,
      len2,
      isBorrowed: true,
    );
  }

  /// Wraps an owned contiguous byte buffer.
  factory FrameBorrowedView.owned(Uint8List bytes) {
    return FrameBorrowedView._(bytes, 0, bytes.length, _empty, 0, 0,
        isBorrowed: false);
  }

  /// Calls [f] for each segment as `(buffer, offset, length)`.
  ///
  /// This is the lowest-allocation way to consume a borrowed view.
  void forEachSegment(void Function(Uint8List buf, int offset, int length) f) {
    _ensureValid();
    final n1 = _len1;
    if (n1 != 0) f(_buf1, _off1, n1);
    final n2 = _len2;
    if (n2 != 0) f(_buf2, _off2, n2);
  }

  /// Copies the frame into a fresh contiguous `Uint8List`.
  Uint8List toBytes() {
    _ensureValid();
    final n = length;
    if (n == 0) return _empty;
    final out = Uint8List(n);
    if (_len1 != 0) {
      out.setRange(0, _len1, _buf1, _off1);
    }
    if (_len2 != 0) {
      out.setRange(_len1, n, _buf2, _off2);
    }
    return out;
  }

  /// Returns a byte buffer that is safe to retain.
  ///
  /// - If [isBorrowed] is `true`, this returns a copy.
  /// - If [isBorrowed] is `false` and contiguous, this returns the owned bytes.
  Uint8List toOwnedBytes() {
    _ensureValid();
    if (!isBorrowed && _off1 == 0 && _len1 == _buf1.length && _len2 == 0) {
      return _buf1;
    }
    return toBytes();
  }

  void _ensureValid() {
    if (!isBorrowed) return;
    if (_valid) return;
    throw StateError(
      'FrameBorrowedView was used after the decoding callback returned. '
      'Borrowed frames are only valid during the callback; call toOwnedBytes() '
      'inside the callback if you need to retain bytes.',
    );
  }
}

/// Invalidates a borrowed view after the consumer callback returns.
///
/// This is an internal helper used by borrowed drivers to fail fast on
/// accidental use-after-callback.
///
/// Not exported from `package:framer/framer.dart`.
void invalidateBorrowedView(FrameBorrowedView view) {
  if (!view.isBorrowed) return;
  view._valid = false;
}
