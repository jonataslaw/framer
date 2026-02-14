import 'dart:typed_data';

/// A pool of reusable byte buffers.
///
/// This is used by pooled framing APIs to reduce per-frame allocations.
abstract interface class BufferPool {
  /// Returns a buffer with capacity >= [minCapacity].
  Uint8List rent(int minCapacity);

  /// Returns [buffer] to the pool for reuse.
  void release(Uint8List buffer);
}

@pragma('vm:prefer-inline')
int _nextPow2(int n) => n <= 1 ? 1 : 1 << ((n - 1).bitLength);

/// A simple power-of-two bucketed buffer pool.
///
/// Notes:
/// - This pool is not synchronized; intended for single-isolate use.
/// - Buffers are bucketed by power-of-two capacity.
/// - The pool is bounded by [maxPerBucket] to avoid unbounded growth.
final class SimpleBufferPool implements BufferPool {
  SimpleBufferPool({
    this.minBucketSize = 256,
    this.maxPerBucket = 32,
  }) {
    if (minBucketSize <= 0) {
      throw ArgumentError.value(minBucketSize, 'minBucketSize', 'Must be > 0.');
    }
    if ((minBucketSize & (minBucketSize - 1)) != 0) {
      throw ArgumentError.value(
        minBucketSize,
        'minBucketSize',
        'Must be a power of two.',
      );
    }
    if (maxPerBucket < 0) {
      throw ArgumentError.value(maxPerBucket, 'maxPerBucket', 'Must be >= 0.');
    }
  }

  final int minBucketSize;
  final int maxPerBucket;

  final Map<int, List<Uint8List>> _buckets = <int, List<Uint8List>>{};

  @override
  Uint8List rent(int minCapacity) {
    if (minCapacity < 0) {
      throw RangeError.value(minCapacity, 'minCapacity', 'Must be >= 0.');
    }
    if (minCapacity == 0) return Uint8List(0);

    var cap = _nextPow2(minCapacity);
    if (cap < minBucketSize) cap = minBucketSize;

    final list = _buckets[cap];
    if (list != null && list.isNotEmpty) {
      return list.removeLast();
    }
    return Uint8List(cap);
  }

  @override
  void release(Uint8List buffer) {
    final cap = buffer.length;
    if (cap == 0) return;
    // Only retain power-of-two buffers (what rent() creates).
    if ((cap & (cap - 1)) != 0) return;

    // If the pool is configured to keep nothing, avoid allocating a bucket.
    if (maxPerBucket == 0) return;

    final list = _buckets.putIfAbsent(cap, () => <Uint8List>[]);
    if (list.length >= maxPerBucket) return;
    list.add(buffer);
  }
}
