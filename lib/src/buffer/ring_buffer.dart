import 'dart:typed_data';

@pragma('vm:prefer-inline')
int _ceilPow2(int v) => v <= 1 ? 1 : 1 << ((v - 1).bitLength);

@pragma('vm:prefer-inline')
int _normalizePow2Capacity(int requested, int min) {
  if (requested <= 0) {
    throw ArgumentError.value(requested, 'capacity', 'Must be > 0.');
  }
  final int atLeastMin = requested < min ? min : requested;
  return _ceilPow2(atLeastMin);
}

@pragma('vm:prefer-inline')
int _checkedSliceLength(
  int listLength,
  int offset,
  int? length,
  String lengthName,
) {
  if (offset < 0 || offset > listLength) {
    throw RangeError.range(offset, 0, listLength, 'offset');
  }
  final int remaining = listLength - offset;
  final int requested = length ?? remaining;
  if (requested < 0 || requested > remaining) {
    throw RangeError.range(requested, 0, remaining, lengthName);
  }
  return requested;
}

/// High-performance fixed-capacity ring buffer for bytes.
///
/// Properties:
/// - Capacity is rounded up to a power of two (>= 16) to enable `& _mask`.
/// - Stores exactly [capacity] bytes (no wasted sentinel slot).
/// - Bulk read/write do at most two `setRange` copies.
/// - Optional span API (zero-copy *views*):
///   - [readableSpan]/[readableSpan2] and [writableSpan]/[writableSpan2]
///     return contiguous views into internal storage.
///   - Commit via [advanceRead]/[advanceWrite].
///
/// ## Span lifetime contract
/// The spans are *borrowed views* into internal storage:
/// - They are valid only until the next operation that can overwrite those
///   bytes (any write/advanceWrite can overwrite readable bytes later; any
///   advanceRead changes which bytes are considered readable).
/// - Do not store spans beyond the immediate parsing/IO step.
///
/// Not thread-safe; intended for a single isolate.
final class RingBuffer {
  RingBuffer(int capacity) : this._(_normalizePow2Capacity(capacity, 16));

  RingBuffer._(this._capacity)
      : _mask = _capacity - 1,
        _buffer = Uint8List(_capacity);

  static final Uint8List _empty = Uint8List(0);

  final int _capacity;
  final int _mask;
  final Uint8List _buffer;

  int _head = 0; // next read index
  int _tail = 0; // next write index
  int _size = 0; // readable bytes

  // ---------------------------
  // Basic properties
  // ---------------------------

  @pragma('vm:prefer-inline')
  int get capacity => _capacity;

  @pragma('vm:prefer-inline')
  int get length => _size;

  @pragma('vm:prefer-inline')
  int get available => _capacity - _size;

  @pragma('vm:prefer-inline')
  bool get isEmpty => _size == 0;

  @pragma('vm:prefer-inline')
  bool get isFull => _size == _capacity;

  // ---------------------------
  // Single-byte operations
  // ---------------------------

  /// Writes a single byte. Returns `false` if full.
  @pragma('vm:prefer-inline')
  bool writeByte(int byte) {
    final int size = _size;
    if (size == _capacity) return false;
    _buffer[_tail] = byte; // Uint8List enforces 0..255
    _tail = (_tail + 1) & _mask;
    _size = size + 1;
    return true;
  }

  /// Reads a single byte. Returns `-1` if empty.
  @pragma('vm:prefer-inline')
  int readByte() {
    final int size = _size;
    if (size == 0) return -1;
    final int head = _head;
    final int byte = _buffer[head];
    _head = (head + 1) & _mask;
    _size = size - 1;
    return byte;
  }

  /// Peeks a byte at [index] from the current read position.
  /// Returns `-1` if out of range.
  @pragma('vm:prefer-inline')
  int peekAt(int index) {
    final int size = _size;
    if (index < 0 || index >= size) return -1;
    return _buffer[(_head + index) & _mask];
  }

  // ---------------------------
  // Bulk operations (copying)
  // ---------------------------

  int write(Uint8List src, [int offset = 0, int? length]) {
    final int requested =
        _checkedSliceLength(src.length, offset, length, 'length');
    if (requested == 0) return 0;
    return _writeChecked(src, offset, requested);
  }

  /// Writes all requested bytes or returns `false` if insufficient space.
  bool writeAll(Uint8List src, [int offset = 0, int? length]) {
    final int requested =
        _checkedSliceLength(src.length, offset, length, 'length');
    if (requested == 0) return true;

    final int avail = _capacity - _size;
    if (requested > avail) return false;

    final int wrote = _writeChecked(src, offset, requested);
    assert(wrote == requested);
    return true;
  }

  @pragma('vm:prefer-inline')
  int _writeChecked(Uint8List src, int offset, int requested) {
    final int size = _size;
    final int cap = _capacity;
    final int avail = cap - size;
    if (avail == 0) return 0;

    final int toWrite = requested <= avail ? requested : avail;

    final Uint8List buf = _buffer;
    final int tail = _tail;

    int first = cap - tail;
    if (first > toWrite) first = toWrite;

    buf.setRange(tail, tail + first, src, offset);

    final int second = toWrite - first;
    if (second != 0) {
      buf.setRange(0, second, src, offset + first);
    }

    _tail = (tail + toWrite) & _mask;
    _size = size + toWrite;
    return toWrite;
  }

  int read(Uint8List dst, [int offset = 0, int? maxLength]) {
    final int requested =
        _checkedSliceLength(dst.length, offset, maxLength, 'maxLength');
    if (requested == 0) return 0;
    return _readChecked(dst, offset, requested);
  }

  @pragma('vm:prefer-inline')
  int _readChecked(Uint8List dst, int offset, int requested) {
    final int size = _size;
    if (size == 0) return 0;

    final int toRead = requested <= size ? requested : size;

    final Uint8List buf = _buffer;
    final int cap = _capacity;
    final int head = _head;

    int first = cap - head;
    if (first > toRead) first = toRead;

    dst.setRange(offset, offset + first, buf, head);

    final int second = toRead - first;
    if (second != 0) {
      dst.setRange(offset + first, offset + toRead, buf, 0);
    }

    _head = (head + toRead) & _mask;
    _size = size - toRead;
    return toRead;
  }

  int peek(Uint8List dst, [int offset = 0, int? maxLength]) {
    final int requested =
        _checkedSliceLength(dst.length, offset, maxLength, 'maxLength');
    if (requested == 0) return 0;

    final int size = _size;
    if (size == 0) return 0;

    final int toPeek = requested <= size ? requested : size;

    final Uint8List buf = _buffer;
    final int cap = _capacity;
    final int head = _head;

    int first = cap - head;
    if (first > toPeek) first = toPeek;

    dst.setRange(offset, offset + first, buf, head);

    final int second = toPeek - first;
    if (second != 0) {
      dst.setRange(offset + first, offset + toPeek, buf, 0);
    }

    return toPeek;
  }

  /// Skips up to [count] bytes (consumes them).
  /// Returns the number of bytes skipped.
  int skip(int count) {
    if (count < 0) {
      throw RangeError.value(count, 'count', 'Must be >= 0.');
    }
    final int size = _size;
    final int toSkip = count <= size ? count : size;
    if (toSkip == 0) return 0;

    _head = (_head + toSkip) & _mask;
    _size = size - toSkip;
    return toSkip;
  }

  @pragma('vm:prefer-inline')
  void clear() {
    _head = 0;
    _tail = 0;
    _size = 0;
  }

  // ---------------------------
  // Zero-copy span API
  // ---------------------------

  /// Length of the first contiguous readable region.
  @pragma('vm:prefer-inline')
  int get readableContiguousLength {
    final int size = _size;
    if (size == 0) return 0;
    final int toEnd = _capacity - _head;
    return size < toEnd ? size : toEnd;
  }

  /// Length of the first contiguous writable region.
  @pragma('vm:prefer-inline')
  int get writableContiguousLength {
    final int free = _capacity - _size;
    if (free == 0) return 0;
    final int toEnd = _capacity - _tail;
    return free < toEnd ? free : toEnd;
  }

  /// First contiguous readable span (view into internal storage).
  Uint8List get readableSpan {
    final int len = readableContiguousLength;
    if (len == 0) return _empty;
    final int head = _head;
    return Uint8List.sublistView(_buffer, head, head + len);
  }

  /// Second readable span (only non-empty if wrapped).
  Uint8List get readableSpan2 {
    final int size = _size;
    if (size == 0) return _empty;

    final int head = _head;
    final int first = _capacity - head;
    if (size <= first) return _empty;

    return Uint8List.sublistView(_buffer, 0, size - first);
  }

  /// First contiguous writable span (view into internal storage).
  Uint8List get writableSpan {
    final int len = writableContiguousLength;
    if (len == 0) return _empty;
    final int tail = _tail;
    return Uint8List.sublistView(_buffer, tail, tail + len);
  }

  /// Second writable span (only non-empty if wrapped).
  Uint8List get writableSpan2 {
    final int free = _capacity - _size;
    if (free == 0) return _empty;

    final int tail = _tail;
    final int first = _capacity - tail;
    if (free <= first) return _empty;

    return Uint8List.sublistView(_buffer, 0, free - first);
  }

  /// Commits that you wrote [count] bytes into [writableSpan]/[writableSpan2].
  void advanceWrite(int count) {
    if (count < 0) {
      throw RangeError.value(count, 'count', 'Must be >= 0.');
    }
    final int free = _capacity - _size;
    if (count > free) {
      throw RangeError.range(count, 0, free, 'count');
    }
    _tail = (_tail + count) & _mask;
    _size += count;
  }

  /// Unchecked variant for ultra-hot paths (debug asserts only).
  @pragma('vm:prefer-inline')
  void advanceWriteUnchecked(int count) {
    assert(count >= 0 && count <= (_capacity - _size));
    _tail = (_tail + count) & _mask;
    _size += count;
  }

  /// Commits that you consumed [count] bytes from [readableSpan]/[readableSpan2].
  void advanceRead(int count) {
    if (count < 0) {
      throw RangeError.value(count, 'count', 'Must be >= 0.');
    }
    final int size = _size;
    if (count > size) {
      throw RangeError.range(count, 0, size, 'count');
    }
    _head = (_head + count) & _mask;
    _size = size - count;
  }

  /// Unchecked variant for ultra-hot paths (debug asserts only).
  @pragma('vm:prefer-inline')
  void advanceReadUnchecked(int count) {
    assert(count >= 0 && count <= _size);
    _head = (_head + count) & _mask;
    _size -= count;
  }

  // ---------------------------
  // Helpers / extraction
  // ---------------------------

  /// Copies all buffered bytes (FIFO order) without consuming them.
  Uint8List toBytes() {
    final int size = _size;
    if (size == 0) return _empty;
    final out = Uint8List(size);

    final int head = _head;
    final int cap = _capacity;

    int first = cap - head;
    if (first > size) first = size;

    out.setRange(0, first, _buffer, head);

    final int second = size - first;
    if (second != 0) {
      out.setRange(first, size, _buffer, 0);
    }
    return out;
  }

  static const int _nativeIndexThreshold = 64;

  /// Finds the first occurrence of [byte] in readable data.
  /// Returns index from read position, or `-1` if not found.
  int indexOf(int byte) {
    return indexOfFrom(byte, 0);
  }

  /// Finds the first occurrence of [byte] starting at [start] (inclusive).
  ///
  /// Returns the index from the current read position, or `-1` if not found.
  int indexOfFrom(int byte, int start) {
    final int size = _size;
    if (size == 0) return -1;

    if (start < 0 || start > size) {
      throw RangeError.range(start, 0, size, 'start');
    }
    if (start == size) return -1;

    assert(byte >= 0 && byte <= 255);

    final Uint8List buf = _buffer;
    final int head = _head;
    final int cap = _capacity;

    int first = cap - head;
    if (first > size) first = size;

    // Start in region 1.
    if (start < first) {
      final int r1Start = head + start;
      final int r1Len = first - start;
      if (r1Len >= _nativeIndexThreshold) {
        final view = Uint8List.sublistView(buf, r1Start, r1Start + r1Len);
        final i = view.indexOf(byte);
        if (i >= 0) return start + i;
      } else {
        for (var i = 0; i < r1Len; i++) {
          if (buf[r1Start + i] == byte) return start + i;
        }
      }

      final int second = size - first;
      if (second == 0) return -1;

      if (second >= _nativeIndexThreshold) {
        final view = Uint8List.sublistView(buf, 0, second);
        final i = view.indexOf(byte);
        return i >= 0 ? first + i : -1;
      } else {
        for (var i = 0; i < second; i++) {
          if (buf[i] == byte) return first + i;
        }
        return -1;
      }
    }

    // Start in region 2.
    final int second = size - first;
    final int r2Start = start - first;
    final int r2Len = second - r2Start;
    if (r2Len <= 0) return -1;

    if (r2Len >= _nativeIndexThreshold) {
      final view = Uint8List.sublistView(buf, r2Start, r2Start + r2Len);
      final i = view.indexOf(byte);
      return i >= 0 ? start + i : -1;
    } else {
      for (var i = 0; i < r2Len; i++) {
        if (buf[r2Start + i] == byte) return start + i;
      }
      return -1;
    }
  }

  /// Reads through the first occurrence of [delimiter] (inclusive).
  /// Returns `null` if [delimiter] is not currently present.
  Uint8List? readUntil(int delimiter) {
    final int idx = indexOf(delimiter);
    if (idx < 0) return null;

    final int n = idx + 1;
    final out = Uint8List(n);
    final int got = _readChecked(out, 0, n);
    assert(got == n);
    return out;
  }

  // ---------------------------
  // Unsafe internals (for zero-copy integration)
  // ---------------------------

  /// Internal storage buffer.
  ///
  /// This is exposed for advanced zero-copy integrations (for example,
  /// building borrowed frame views without allocating `sublistView`s).
  ///
  /// Notes:
  /// - The returned [Uint8List] is fixed-length (it cannot be resized).
  /// - Mutating its contents will corrupt buffered data and violates ring
  ///   buffer invariants.
  /// - Prefer [readableSpan]/[readableSpan2] and [writableSpan]/[writableSpan2]
  ///   unless you are implementing a codec/driver that follows the lifetime
  ///   rules described on this type.
  Uint8List get storageUnsafe => _buffer;

  /// Current read index into [storageUnsafe].
  ///
  /// This is exposed for advanced zero-copy integrations.
  ///
  /// Using this together with [storageUnsafe] lets you build borrowed views
  /// without allocating typed-data view objects on the hot path.
  int get headIndex => _head;
}
