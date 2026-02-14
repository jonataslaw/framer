import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:framer/src/util/byte_accumulator.dart';
import 'package:test/test.dart';

void main() {
  group('RingBuffer edge cases', () {
    test('validates constructor and slice parameters', () {
      expect(() => RingBuffer(0), throwsArgumentError);

      final rb = RingBuffer(16);
      final src = Uint8List.fromList([1, 2, 3]);

      expect(() => rb.write(src, -1), throwsRangeError);
      expect(() => rb.write(src, 0, 4), throwsRangeError);
      expect(() => rb.read(Uint8List(2), 3), throwsRangeError);
      expect(() => rb.peek(Uint8List(2), 0, 3), throwsRangeError);
      expect(() => rb.writeAll(src, 1, 5), throwsRangeError);
    });

    test('writeAll handles zero-length and capacity checks', () {
      final rb = RingBuffer(16);
      expect(rb.writeAll(Uint8List(4), 0, 0), isTrue);

      final ok = rb.writeAll(Uint8List(16));
      final noSpace = rb.writeAll(Uint8List(1));

      expect(ok, isTrue);
      expect(noSpace, isFalse);
    });

    test('peek handles empty and wrapped two-segment reads', () {
      final rb = RingBuffer(16);

      expect(rb.peek(Uint8List(4)), 0);
      expect(rb.peek(Uint8List(0)), 0);

      rb.write(Uint8List.fromList(List<int>.generate(12, (i) => i)));
      rb.read(Uint8List(10)); // advance head near tail
      rb.write(Uint8List.fromList(List<int>.generate(10, (i) => 100 + i)));

      final out = Uint8List(12);
      final got = rb.peek(out);

      expect(got, 12);
      expect(out, [10, 11, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109]);
    });

    test('skip/clear/advance APIs enforce bounds', () {
      final rb = RingBuffer(16);
      rb.write(Uint8List.fromList([1, 2, 3, 4]));

      expect(() => rb.skip(-1), throwsRangeError);
      expect(rb.skip(2), 2);
      expect(rb.length, 2);

      rb.clear();
      expect(rb.length, 0);

      expect(() => rb.advanceWrite(-1), throwsRangeError);
      expect(() => rb.advanceWrite(rb.capacity + 1), throwsRangeError);

      final span = rb.writableSpan;
      span.setRange(0, 3, [7, 8, 9]);
      rb.advanceWriteUnchecked(3);
      expect(rb.length, 3);

      expect(() => rb.advanceRead(-1), throwsRangeError);
      expect(() => rb.advanceRead(4), throwsRangeError);
      rb.advanceReadUnchecked(2);
      expect(rb.length, 1);
    });

    test('indexOfFrom validates start and scans wrapped region-2 fast path',
        () {
      final rb = RingBuffer(128);

      rb.write(Uint8List.fromList(List<int>.generate(100, (i) => i)));
      rb.skip(80); // head near end
      rb.write(Uint8List.fromList(List<int>.generate(100, (i) => 100 + i)));

      expect(() => rb.indexOfFrom(1, -1), throwsRangeError);
      expect(() => rb.indexOfFrom(1, rb.length + 1), throwsRangeError);

      // start in region 2 with r2Len >= 64 to exercise the native index path.
      expect(rb.indexOfFrom(180, 50), 100);
      expect(rb.indexOfFrom(250, 50), -1);
    });
  });

  group('ByteAccumulator', () {
    test('supports add/clear/take and validates count', () {
      final rb = RingBuffer(16);
      rb.write(Uint8List.fromList([1, 2, 3]));

      final acc = ByteAccumulator(maxLength: 16, initialCapacity: 1);
      expect(acc.isEmpty, isTrue);

      expect(() => acc.addFromRing(rb, -1), throwsRangeError);
      acc.addFromRing(rb, 0);
      expect(acc.length, 0);

      acc.addByte(9);
      acc.addFromRing(rb, 3);
      expect(acc.length, 4);

      acc.clear();
      expect(acc.length, 0);
      expect(acc.takeBytes(), isEmpty);
    });

    test('detaches large fully-used buffer and resets internal storage', () {
      final rb = RingBuffer(4096);
      final data =
          Uint8List.fromList(List<int>.generate(4096, (i) => i & 0xFF));
      rb.write(data);

      final acc = ByteAccumulator(maxLength: 8192, initialCapacity: 4096);
      acc.addFromRing(rb, 4096);
      final out = acc.takeBytes();

      expect(out.length, 4096);
      expect(out[0], data[0]);
      expect(out[4095], data[4095]);
      expect(acc.length, 0);

      acc.addByte(1);
      expect(acc.length, 1);
    });

    test('enforces maxLength', () {
      final acc = ByteAccumulator(maxLength: 4, initialCapacity: 1);
      acc.addByte(1);
      acc.addByte(2);
      acc.addByte(3);
      acc.addByte(4);

      expect(() => acc.addByte(5), throwsA(isA<FrameTooLargeException>()));
    });
  });
}
