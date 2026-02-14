import 'dart:convert';
import 'dart:typed_data';

import 'package:framer/src/buffer/byte_stream_reader.dart';
import 'package:test/test.dart';

void main() {
  group('ByteStreamReader basics', () {
    test('validates constructor and exposes core getters', () async {
      expect(
        () => ByteStreamReader(Stream<List<int>>.empty(), maxBuffered: 0),
        throwsArgumentError,
      );

      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList([1, 2, 3]),
        ]),
        capacity: 8,
        maxBuffered: 32,
      );

      expect(reader.capacity, 16); // RingBuffer minimum normalized capacity.
      expect(reader.maxBuffered, 32);
      expect(reader.length, 0);
      expect(reader.span1, isEmpty);
      expect(reader.span2, isEmpty);

      final ok = await reader.fill(2);
      expect(ok, isTrue);
      expect(reader.length, greaterThanOrEqualTo(2));

      reader.advance(1);
      expect(reader.length, greaterThanOrEqualTo(1));

      await reader.cancel();
    });

    test('fill validates arguments and EOF contract', () async {
      final reader = ByteStreamReader(Stream<List<int>>.empty(), capacity: 16);

      expect(() => reader.fill(-1), throwsRangeError);
      expect(() => reader.fill(reader.capacity + 1), throwsRangeError);
      expect(await reader.fill(0), isTrue);
      expect(await reader.fill(1), isFalse);
    });
  });

  group('ByteStreamReader primitive reads', () {
    test('tryReadUint8 and tryReadUint16BE handle empty and wrapped states',
        () {
      final reader = ByteStreamReader(Stream<List<int>>.empty(), capacity: 16);

      expect(reader.tryReadUint8(), isNull);
      reader.buffer.write(Uint8List.fromList([0xAA]));
      expect(reader.tryReadUint8(), 0xAA);

      reader.buffer.write(Uint8List.fromList([0x12, 0x34]));
      expect(reader.tryReadUint16BE(), 0x1234);

      // Force a wrapped 16-bit read (1 byte in span1, 1 in span2).
      reader.buffer.clear();
      reader.buffer.write(Uint8List(15));
      reader.buffer.skip(15);
      reader.buffer.write(Uint8List.fromList([0x12, 0x34]));

      expect(reader.tryReadUint16BE(), 0x1234);
      expect(reader.tryReadUint16BE(), isNull);
    });

    test('tryReadUint32BE handles contiguous and all wrapped split variants',
        () {
      final reader = ByteStreamReader(Stream<List<int>>.empty(), capacity: 16);

      expect(reader.tryReadUint32BE(), isNull);

      reader.buffer.write(Uint8List.fromList([0x01, 0x02, 0x03, 0x04]));
      expect(reader.tryReadUint32BE(), 0x01020304);

      int readWrapped32(int firstSpanLen, List<int> bytes) {
        reader.buffer.clear();
        final cap = reader.buffer.capacity;
        reader.buffer.write(Uint8List(cap - firstSpanLen));
        reader.buffer.skip(cap - firstSpanLen);
        reader.buffer.write(Uint8List.fromList(bytes));
        return reader.tryReadUint32BE()!;
      }

      // a == 1
      expect(readWrapped32(1, [0x01, 0x0A, 0x0B, 0x0C]), 0x010A0B0C);
      // a == 2
      expect(readWrapped32(2, [0x01, 0x02, 0x0A, 0x0B]), 0x01020A0B);
      // a == 3
      expect(readWrapped32(3, [0x01, 0x02, 0x03, 0x0A]), 0x0102030A);
    });

    test('tryReadVarint32 handles incomplete and malformed inputs', () {
      final reader = ByteStreamReader(Stream<List<int>>.empty(), capacity: 16);

      expect(reader.tryReadVarint32(), isNull);

      reader.buffer.write(Uint8List.fromList([0x80]));
      expect(reader.tryReadVarint32(), isNull);
      reader.buffer.clear();

      reader.buffer.write(Uint8List.fromList([0xAC, 0x02])); // 300
      expect(reader.tryReadVarint32(), 300);

      reader.buffer.write(Uint8List.fromList([0xFF, 0xFF, 0xFF, 0xFF, 0xF0]));
      expect(() => reader.tryReadVarint32(), throwsFormatException);
      reader.buffer.clear();

      reader.buffer.write(Uint8List.fromList([0x80, 0x80, 0x80, 0x80, 0x80]));
      expect(() => reader.tryReadVarint32(), throwsFormatException);
    });
  });

  group('ByteStreamReader convenience reads', () {
    test('readExact validates size, reads data, and throws on EOF', () async {
      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList([1]),
          Uint8List.fromList([2, 3]),
        ]),
        maxBuffered: 4,
      );

      expect(() => reader.readExact(-1), throwsRangeError);
      expect(() => reader.readExact(5), throwsStateError);
      expect(await reader.readExact(0), isEmpty);
      expect(await reader.readExact(3), [1, 2, 3]);

      expect(() => reader.readExact(1), throwsStateError);
    });

    test('readUntilByte validates delimiter and handles standard flows',
        () async {
      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList('|abc|tail'.codeUnits),
        ]),
        maxBuffered: 64,
      );

      expect(() => reader.readUntilByte(-1), throwsRangeError);
      expect(() => reader.readUntilByte(256), throwsRangeError);

      final first = await reader.readUntilByte('|'.codeUnitAt(0));
      final second = await reader.readUntilByte('|'.codeUnitAt(0));

      expect(first, isEmpty);
      expect(second, 'abc'.codeUnits);
    });

    test('readUntilByte returns remaining bytes at EOF then null', () async {
      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList('tail-without-delimiter'.codeUnits),
        ]),
      );

      final first = await reader.readUntilByte('|'.codeUnitAt(0));
      final second = await reader.readUntilByte('|'.codeUnitAt(0));

      expect(first, 'tail-without-delimiter'.codeUnits);
      expect(second, isNull);
    });

    test('readUntilByte joins multiple spilled chunks before delimiter',
        () async {
      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList(List<int>.filled(16, 0x61)), // a * 16 (fills rb)
          Uint8List.fromList('bbb|'.codeUnits),
        ]),
        capacity: 16,
        maxBuffered: 128,
      );

      final out = await reader.readUntilByte('|'.codeUnitAt(0));
      expect(out, isNotNull);
      expect(utf8.decode(out!), '${'a' * 16}bbb');
    });

    test('readUntilByte joins multiple spilled chunks at EOF', () async {
      final reader = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList(List<int>.filled(16, 0x61)),
          Uint8List.fromList('bbb'.codeUnits),
        ]),
        capacity: 16,
        maxBuffered: 128,
      );

      final out = await reader.readUntilByte('|'.codeUnitAt(0));
      expect(out, isNotNull);
      expect(utf8.decode(out!), '${'a' * 16}bbb');
    });

    test('readUntilByte enforces maxBuffered in all overflow modes', () async {
      final delimiter = '|'.codeUnitAt(0);

      // Delimiter found after too many bytes.
      final foundTooLate = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList('abcdefghijk|'.codeUnits), // 11 bytes before delim
        ]),
        capacity: 32,
        maxBuffered: 10,
      );
      await expectLater(
        foundTooLate.readUntilByte(delimiter),
        throwsStateError,
      );

      // EOF with too many trailing bytes buffered.
      final eofOverflow = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList('abcdefghijk'.codeUnits),
        ]),
        capacity: 32,
        maxBuffered: 10,
      );
      await expectLater(
        eofOverflow.readUntilByte(delimiter),
        throwsStateError,
      );

      // Buffer gets full without delimiter and exceeds maxBuffered.
      final fullOverflow = ByteStreamReader(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList(List<int>.filled(20, 65)),
        ]),
        capacity: 16,
        maxBuffered: 10,
      );
      await expectLater(
        fullOverflow.readUntilByte(delimiter),
        throwsStateError,
      );
    });
  });
}
