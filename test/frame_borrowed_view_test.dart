import 'dart:typed_data';

import 'package:framer/src/frame/frame_borrowed_view.dart';
import 'package:test/test.dart';

void main() {
  test('borrowed two-segment view exposes structure and bytes', () {
    final a = Uint8List.fromList([1, 2, 3, 4]);
    final b = Uint8List.fromList([10, 11, 12, 13]);

    final view = FrameBorrowedView.borrowedSegments(a, 1, 2, b, 0, 3);

    expect(view.isBorrowed, isTrue);
    expect(view.length, 5);
    expect(view.firstLength, 2);
    expect(view.secondLength, 3);
    expect(view.isContiguous, isFalse);
    expect(view.first, [2, 3]);
    expect(view.second, [10, 11, 12]);
    expect(view.toBytes(), [2, 3, 10, 11, 12]);
    expect(view.toOwnedBytes(), [2, 3, 10, 11, 12]);
  });

  test('forEachSegment emits only non-empty segments', () {
    final a = Uint8List.fromList([5, 6, 7, 8]);
    final view = FrameBorrowedView.borrowedSegments(a, 1, 2);

    final seen = <List<int>>[];
    view.forEachSegment((buf, off, len) {
      seen.add([off, len, ...buf.sublist(off, off + len)]);
    });

    expect(seen, [
      [1, 2, 6, 7],
    ]);
  });

  test('owned contiguous view returns original buffer on toOwnedBytes', () {
    final bytes = Uint8List.fromList([9, 8, 7]);
    final view = FrameBorrowedView.owned(bytes);

    expect(view.isBorrowed, isFalse);
    expect(view.isContiguous, isTrue);
    expect(identical(view.toOwnedBytes(), bytes), isTrue);
    expect(view.toBytes(), [9, 8, 7]);
    expect(view.second, isEmpty);
  });

  test('borrowed views fail fast after invalidation', () {
    final bytes = Uint8List.fromList([1, 2, 3]);
    final view = FrameBorrowedView.borrowedSegments(bytes, 0, 3);

    invalidateBorrowedView(view);

    expect(() => view.first, throwsStateError);
    expect(() => view.second, throwsStateError);
    expect(() => view.forEachSegment((_, __, ___) {}), throwsStateError);
    expect(() => view.toBytes(), throwsStateError);
    expect(() => view.toOwnedBytes(), throwsStateError);
  });

  test('invalidating owned view is a no-op', () {
    final bytes = Uint8List.fromList([1, 2]);
    final view = FrameBorrowedView.owned(bytes);

    invalidateBorrowedView(view);

    expect(view.first, [1, 2]);
    expect(view.second, isEmpty);
  });
}
