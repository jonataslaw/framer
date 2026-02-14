import 'dart:convert';
import 'dart:typed_data';

import 'package:framer/extra.dart';
import 'package:framer/framer.dart';
import 'package:framer/unsafe.dart';
import 'package:test/test.dart';

Uint8List _u32be(int n) => Uint8List.fromList([
      (n >> 24) & 0xFF,
      (n >> 16) & 0xFF,
      (n >> 8) & 0xFF,
      n & 0xFF,
    ]);

final class _FinalizeBorrowedCodec
    with FinalizableCodec<Uint8List>
    implements BorrowedBytesCodec {
  final List<int> _acc = <int>[];

  @override
  bool get hasPending => _acc.isNotEmpty;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    while (rb.length > 0) {
      _acc.add(rb.readByte());
    }
    return null;
  }

  @override
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb) {
    while (rb.length > 0) {
      _acc.add(rb.readByte());
    }
    return null;
  }

  @override
  Uint8List? tryFinalize(RingBuffer rb) {
    while (rb.length > 0) {
      _acc.add(rb.readByte());
    }
    if (_acc.isEmpty) return null;
    final out = Uint8List.fromList(_acc);
    _acc.clear();
    return out;
  }
}

void main() {
  group('CrlfLineCodec branch paths', () {
    test('handles pending CR completed by LF in next chunk', () {
      final codec = CrlfLineCodec(maxLineLength: 32);
      final rb = RingBuffer(16);

      rb.write(Uint8List.fromList([
        ...List<int>.filled(15, 0x61),
        0x0D,
      ]));
      expect(codec.tryDecode(rb), isNull);

      // pending CR + no data path
      expect(codec.tryDecode(rb), isNull);

      rb.write(Uint8List.fromList([0x0A]));
      final out = codec.tryDecode(rb);

      expect(out, isNotNull);
      expect(out!.length, 15);
      expect(utf8.decode(out), 'a' * 15);
    });

    test('pending CR with non-LF can overflow maxLineLength', () {
      final codec = CrlfLineCodec(maxLineLength: 15);
      final rb = RingBuffer(16);

      rb.write(Uint8List.fromList([
        ...List<int>.filled(15, 0x61),
        0x0D,
      ]));
      expect(codec.tryDecode(rb), isNull);

      rb.write(Uint8List.fromList([0x58]));
      expect(() => codec.tryDecode(rb), throwsA(isA<FrameTooLargeException>()));
    });

    test('pending CR with non-LF appends CR as data and continues scanning',
        () {
      final codec = CrlfLineCodec(maxLineLength: 64, strict: false);
      final rb = RingBuffer(16);

      rb.write(Uint8List.fromList([
        ...List<int>.filled(15, 0x61),
        0x0D,
      ]));
      expect(codec.tryDecode(rb), isNull); // pendingCR = true

      rb.write(Uint8List.fromList([0x58]));
      expect(codec.tryDecode(rb), isNull);

      rb.write(Uint8List.fromList('\n'.codeUnits));
      final out = codec.tryDecode(rb)!;
      expect(utf8.decode(out), '${'a' * 15}\rX');
    });

    test('strict mode rejects LF-without-CR and overlong line with LF present',
        () {
      final strict = CrlfLineCodec();
      final rb1 = RingBuffer(16)..write(Uint8List.fromList([0x0A]));
      expect(
          () => strict.tryDecode(rb1), throwsA(isA<MalformedFrameException>()));

      final rb2 = RingBuffer(16)
        ..write(Uint8List.fromList('abc\r\n'.codeUnits));
      final tooSmall = CrlfLineCodec(maxLineLength: 2);
      expect(() => tooSmall.tryDecode(rb2),
          throwsA(isA<FrameTooLargeException>()));
    });

    test('spills full buffer then returns accumulated line on delimiter', () {
      final codec = CrlfLineCodec(maxLineLength: 64);
      final rb = RingBuffer(16);

      rb.write(Uint8List.fromList(List<int>.filled(16, 0x61)));
      expect(codec.tryDecode(rb), isNull); // spill path (rb full, no LF)

      rb.write(Uint8List.fromList('bb\r\n'.codeUnits));
      final out = codec.tryDecode(rb);

      expect(out, isNotNull);
      expect(utf8.decode(out!), '${'a' * 16}bb');
    });

    test('throws when buffered line exceeds maxLineLength without LF', () {
      final codec = CrlfLineCodec(maxLineLength: 5);
      final rb = RingBuffer(16)..write(Uint8List.fromList('abcdef'.codeUnits));

      expect(() => codec.tryDecode(rb), throwsA(isA<FrameTooLargeException>()));
    });
  });

  group('Delimiter codec borrowed/non-borrowed edge paths', () {
    test('throws maxFrameSize when delimiter found too late', () {
      final codec = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 2);
      final rb = RingBuffer(16)..write(Uint8List.fromList('abc|'.codeUnits));

      expect(() => codec.tryDecode(rb), throwsA(isA<FrameTooLargeException>()));
    });

    test('throws maxFrameSize when no delimiter found', () {
      final codec = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 2);
      final rb = RingBuffer(16)..write(Uint8List.fromList('abc'.codeUnits));

      expect(() => codec.tryDecode(rb), throwsA(isA<FrameTooLargeException>()));
    });

    test('borrowed decoding returns empty frame and spilled owned frame', () {
      final codec = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 64);

      final rb1 = RingBuffer(16)..write(Uint8List.fromList('|'.codeUnits));
      final e = codec.tryDecodeBorrowed(rb1)!;
      expect(e.isBorrowed, isFalse);
      expect(e.toOwnedBytes(), isEmpty);

      final rb2 = RingBuffer(16)
        ..write(Uint8List.fromList(List<int>.filled(16, 0x61)));
      expect(codec.tryDecodeBorrowed(rb2), isNull); // spill into _acc

      rb2.write(Uint8List.fromList('b|'.codeUnits));
      final out = codec.tryDecodeBorrowed(rb2)!;
      expect(out.isBorrowed, isFalse);
      expect(utf8.decode(out.toOwnedBytes()), '${'a' * 16}b');
    });

    test('borrowed path enforces maxFrameSize with and without delimiter', () {
      final foundTooLate = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 2);
      final rb1 = RingBuffer(16)..write(Uint8List.fromList('abc|'.codeUnits));
      expect(
        () => foundTooLate.tryDecodeBorrowed(rb1),
        throwsA(isA<FrameTooLargeException>()),
      );

      final noDelimiter = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 2);
      final rb2 = RingBuffer(16)..write(Uint8List.fromList('abc'.codeUnits));
      expect(
        () => noDelimiter.tryDecodeBorrowed(rb2),
        throwsA(isA<FrameTooLargeException>()),
      );
    });
  });

  group('LengthPrefixed borrowed edge paths', () {
    test('borrowed path validates max size and zero-length frame', () {
      final tooSmall = LengthPrefixedCodec.u32be(maxFrameSize: 4);
      final rb1 = RingBuffer(16)..write(_u32be(5));
      expect(
        () => tooSmall.tryDecodeBorrowed(rb1),
        throwsA(isA<FrameTooLargeException>()),
      );

      final codec = LengthPrefixedCodec.u32be(maxFrameSize: 64);
      final rb2 = RingBuffer(16)..write(_u32be(0));
      final empty = codec.tryDecodeBorrowed(rb2)!;
      expect(empty.isBorrowed, isFalse);
      expect(empty.toOwnedBytes(), isEmpty);
    });

    test('borrowed fast path covers wrapped two-segment payload', () {
      final codec = LengthPrefixedCodec.u32be(maxFrameSize: 64);
      final rb = RingBuffer(16);

      rb.write(Uint8List(11));
      rb.skip(11); // head = tail = 11
      rb.write(_u32be(4));
      rb.write(Uint8List.fromList([1, 2, 3, 4]));

      final out = codec.tryDecodeBorrowed(rb)!;
      expect(out.isBorrowed, isTrue);
      expect(out.firstLength, 1);
      expect(out.secondLength, 3);
      expect(out.toOwnedBytes(), [1, 2, 3, 4]);
    });

    test('borrowed slow path materializes owned payload across partial reads',
        () {
      final codec = LengthPrefixedCodec.u32be(maxFrameSize: 64);
      final rb = RingBuffer(16);

      rb.write(Uint8List.fromList([..._u32be(5), 1, 2]));
      expect(codec.tryDecodeBorrowed(rb), isNull); // partial payload copy
      expect(codec.tryDecodeBorrowed(rb), isNull); // available == 0 path

      rb.write(Uint8List.fromList([3, 4, 5]));
      final out = codec.tryDecodeBorrowed(rb)!;

      expect(out.isBorrowed, isFalse);
      expect(out.toOwnedBytes(), [1, 2, 3, 4, 5]);
    });
  });

  group('DelimiterSequence codec edge paths', () {
    test('validates ring capacity against delimiter length', () {
      final codec = DelimiterSequenceCodec(List<int>.filled(17, 0x41));
      final rb = RingBuffer(16);

      expect(() => codec.tryDecode(rb), throwsStateError);
    });

    test('returns empty frame when delimiter starts at index 0', () {
      final codec = DelimiterSequenceCodec([0x0D, 0x0A]);
      final rb = RingBuffer(16)..write(Uint8List.fromList([0x0D, 0x0A]));

      final out = codec.tryDecode(rb);
      expect(out, isNotNull);
      expect(out, isEmpty);
    });

    test('throws maxFrameSize with found and not-found delimiter paths', () {
      final found = DelimiterSequenceCodec([0x0D, 0x0A], maxFrameSize: 2);
      final rb1 = RingBuffer(16)
        ..write(Uint8List.fromList([1, 2, 3, 0x0D, 0x0A]));
      expect(
          () => found.tryDecode(rb1), throwsA(isA<FrameTooLargeException>()));

      final missing = DelimiterSequenceCodec([0x0D, 0x0A], maxFrameSize: 2);
      final rb2 = RingBuffer(16)..write(Uint8List.fromList([1, 2, 3]));
      expect(
          () => missing.tryDecode(rb2), throwsA(isA<FrameTooLargeException>()));
    });
  });

  group('Model/API coverage paths', () {
    test('SseEvent and GrpcMessage toString include key metadata', () {
      final e = SseEvent(data: 'x', type: 't', id: 'id', retry: 1);
      final g = GrpcMessage(compressed: true, payload: Uint8List(3));

      expect(e.toString(), contains('SseEvent(type: t'));
      expect(g.toString(), contains('GrpcMessage(compressed=true'));
    });

    test('SseCodec handles BOM on first line', () async {
      final codec = SseCodec();
      final wire = Uint8List.fromList([
        0xEF,
        0xBB,
        0xBF,
        ...'data: hi\n\n'.codeUnits,
      ]);
      final frames = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(codec)
          .toList();

      expect(frames, hasLength(1));
      expect(frames.single.data, 'hi');
    });

    test('WebSocketFrame flags/constants/toString and requireMask check',
        () async {
      final frame = WebSocketFrame(
        fin: true,
        opcode: WebSocketFrame.opcodePing,
        masked: false,
        payload: Uint8List.fromList([1]),
      );

      expect(frame.isControl, isTrue);
      expect(frame.isData, isFalse);
      expect(frame.toString(), contains('opcode=0x9'));

      await expectLater(
        Stream<Uint8List>.fromIterable([
          Uint8List.fromList([0x81, 0x00]), // unmasked text frame
        ]).decodeFrames(WebSocketFrameCodec(requireMask: true)).toList(),
        throwsA(isA<MalformedFrameException>()),
      );

      await expectLater(
        Stream<Uint8List>.fromIterable([
          Uint8List.fromList([0x01, 0x00]), // FIN=0 fragmented text frame
        ]).decodeFrames(WebSocketFrameCodec(allowFragmented: false)).toList(),
        throwsA(isA<MalformedFrameException>()),
      );

      await expectLater(
        Stream<Uint8List>.fromIterable([
          Uint8List.fromList([0x80, 0x00]), // FIN=1 continuation frame
        ]).decodeFrames(WebSocketFrameCodec(allowFragmented: false)).toList(),
        throwsA(isA<MalformedFrameException>()),
      );
    });

    test('ContentLengthCodec returns empty body for Content-Length: 0',
        () async {
      final wire = Uint8List.fromList('Content-Length: 0\r\n\r\n'.codeUnits);

      final out = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(ContentLengthCodec())
          .toList();

      expect(out, [isEmpty]);
    });
  });

  test('decodeFramesIntoPooled emits final frame during onDone close callback',
      () async {
    final frames = <Uint8List>[];

    await Stream<List<int>>.fromIterable([
      Uint8List.fromList([1, 2, 3]),
    ]).decodeFramesIntoPooled(
      _FinalizeBorrowedCodec(),
      (f) {
        frames.add(f.detach());
        f.release();
      },
    );

    expect(frames, [
      [1, 2, 3],
    ]);
  });
}
