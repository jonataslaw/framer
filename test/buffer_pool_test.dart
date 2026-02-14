import 'dart:typed_data';

import 'package:framer/extra.dart';
import 'package:framer/src/buffer/pooled_bytes.dart';
import 'package:test/test.dart';

final class _RecordingPool implements BufferPool {
  final List<Uint8List> released = <Uint8List>[];

  @override
  Uint8List rent(int minCapacity) => Uint8List(minCapacity);

  @override
  void release(Uint8List buffer) {
    released.add(buffer);
  }
}

void main() {
  group('SimpleBufferPool', () {
    test('validates constructor arguments', () {
      expect(
        () => SimpleBufferPool(minBucketSize: 0),
        throwsArgumentError,
      );
      expect(
        () => SimpleBufferPool(minBucketSize: 3),
        throwsArgumentError,
      );
      expect(
        () => SimpleBufferPool(maxPerBucket: -1),
        throwsArgumentError,
      );
    });

    test('rent enforces range and rounds to buckets', () {
      final pool = SimpleBufferPool(minBucketSize: 8);

      expect(() => pool.rent(-1), throwsRangeError);

      final zero = pool.rent(0);
      expect(zero, isEmpty);

      final a = pool.rent(1);
      final b = pool.rent(9);
      expect(a.length, 8);
      expect(b.length, 16);
    });

    test('release and rent reuse power-of-two buffers', () {
      final pool = SimpleBufferPool(minBucketSize: 8, maxPerBucket: 2);
      final a = Uint8List(8);

      pool.release(a);
      final b = pool.rent(7);

      expect(identical(a, b), isTrue);
    });

    test('release ignores non-power-of-two and zero-length buffers', () {
      final pool = SimpleBufferPool(minBucketSize: 8);

      final nonPow2 = Uint8List(10);
      pool.release(nonPow2);
      pool.release(Uint8List(0));

      final rented = pool.rent(10);
      expect(identical(rented, nonPow2), isFalse);
      expect(rented.length, 16);
    });

    test('maxPerBucket limits retained buffers', () {
      final pool = SimpleBufferPool(minBucketSize: 8, maxPerBucket: 1);
      final a = Uint8List(8);
      final b = Uint8List(8);

      pool.release(a);
      pool.release(b);

      final r1 = pool.rent(8);
      final r2 = pool.rent(8);

      expect(identical(r1, a), isTrue);
      expect(identical(r2, a), isFalse);
      expect(identical(r2, b), isFalse);
    });

    test('maxPerBucket zero disables retention', () {
      final pool = SimpleBufferPool(minBucketSize: 8, maxPerBucket: 0);
      final a = Uint8List(8);

      pool.release(a);
      final b = pool.rent(8);

      expect(identical(a, b), isFalse);
    });
  });

  group('PooledBytes', () {
    test('pooledBytesFrom validates length range', () {
      final pool = _RecordingPool();
      final buf = Uint8List(4);

      expect(() => pooledBytesFrom(pool, buf, -1), throwsRangeError);
      expect(() => pooledBytesFrom(pool, buf, 5), throwsRangeError);
    });

    test('bytesView uses full buffer directly when fully used', () {
      final pool = _RecordingPool();
      final buf = Uint8List.fromList([1, 2, 3]);
      final frame = pooledBytesFrom(pool, buf, 3);

      expect(identical(frame.buffer, buf), isTrue);
      expect(identical(frame.bytesView, buf), isTrue);
    });

    test('bytesView subviews and detach copies for partial frames', () {
      final pool = _RecordingPool();
      final buf = Uint8List.fromList([10, 11, 12, 13]);
      final frame = pooledBytesFrom(pool, buf, 2);

      final view = frame.bytesView;
      final detached = frame.detach();

      expect(view, [10, 11]);
      expect(detached, [10, 11]);
      expect(identical(detached, buf), isFalse);
    });

    test('release returns buffer and invalidates future access', () {
      final pool = _RecordingPool();
      final buf = Uint8List.fromList([1, 2, 3]);
      final frame = pooledBytesFrom(pool, buf, 2);

      frame.release();

      expect(pool.released, hasLength(1));
      expect(identical(pool.released.single, buf), isTrue);

      expect(() => frame.buffer, throwsStateError);
      expect(() => frame.bytesView, throwsStateError);
      expect(() => frame.detach(), throwsStateError);
      expect(() => frame.release(), throwsStateError);
    });

    test('zero-length frames expose empty views and detach output', () {
      final pool = _RecordingPool();
      final frame = pooledBytesFrom(pool, Uint8List(8), 0);

      expect(frame.bytesView, isEmpty);
      expect(frame.detach(), isEmpty);
    });
  });
}
