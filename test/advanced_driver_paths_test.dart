import 'dart:async';
import 'dart:typed_data';

import 'package:framer/extra.dart';
import 'package:framer/framer.dart';
import 'package:framer/unsafe.dart';
import 'package:test/test.dart';

final class _OneByteCodec implements FrameCodec<int> {
  @override
  bool get hasPending => false;

  @override
  int? tryDecode(RingBuffer rb) {
    if (rb.length == 0) return null;
    return rb.readByte();
  }
}

final class _StallingCodec implements FrameCodec<int> {
  @override
  bool get hasPending => false;

  @override
  int? tryDecode(RingBuffer rb) => null;
}

final class _BorrowedOneByteCodec implements BorrowedBytesCodec {
  @override
  bool get hasPending => false;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    final view = tryDecodeBorrowed(rb);
    return view?.toOwnedBytes();
  }

  @override
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb) {
    if (rb.length == 0) return null;
    final out = FrameBorrowedView.borrowedSegments(
      rb.storageUnsafe,
      rb.headIndex,
      1,
    );
    rb.advanceRead(1);
    return out;
  }
}

class _BorrowedStallingCodec implements BorrowedBytesCodec {
  @override
  bool get hasPending => false;

  @override
  Uint8List? tryDecode(RingBuffer rb) => null;

  @override
  FrameBorrowedView? tryDecodeBorrowed(RingBuffer rb) => null;
}

final class _BorrowedPendingCodec extends _BorrowedStallingCodec {
  @override
  bool get hasPending => true;
}

final class _BorrowedFinalizeCodec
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
  group('Framer/FramerBorrowed low-level paths', () {
    test('Framer getters and List<int> conversion path', () {
      final framer = Framer<int>(_OneByteCodec(), capacity: 8);
      expect(framer.capacity, 16);
      expect(framer.length, 0);
      expect(framer.buffer, isA<RingBuffer>());

      final out = <int>[];
      framer.add([1, 2, 3], out.add); // non-Uint8List input path
      expect(out, [1, 2, 3]);
    });

    test('Framer add hits decodeOneOrThrow path when prefilled full', () {
      final framer = Framer<int>(_OneByteCodec(), capacity: 16);
      framer.buffer.write(Uint8List(framer.capacity));

      final out = <int>[];
      framer.add([9], out.add);

      expect(out, isNotEmpty);
    });

    test('Framer add throws stall in decodeOneOrThrow when full and blocked',
        () {
      final framer = Framer<int>(_StallingCodec(), capacity: 16);
      framer.buffer.write(Uint8List(framer.capacity));

      expect(() => framer.add([1], (_) {}), throwsA(isA<CodecStalledError>()));
    });

    test('FramerBorrowed getters and List<int> conversion path', () {
      final framer = FramerBorrowedBytes(_BorrowedOneByteCodec(), capacity: 8);
      expect(framer.capacity, 16);
      expect(framer.length, 0);
      expect(framer.buffer, isA<RingBuffer>());

      final out = <int>[];
      framer.add([5, 6], (f) => out.add(f.toOwnedBytes().single));
      expect(out, [5, 6]);
    });

    test(
        'FramerBorrowed add detects stall when full and codec makes no progress',
        () {
      final framer =
          FramerBorrowedBytes(_BorrowedStallingCodec(), capacity: 16);
      framer.buffer.write(Uint8List(framer.capacity));

      expect(
        () => framer.add([1], (_) {}),
        throwsA(isA<CodecStalledError>()),
      );
    });

    test('FramerBorrowed decodeOneOrThrow invalidates callback view', () {
      final framer = FramerBorrowedBytes(_BorrowedOneByteCodec(), capacity: 16);
      framer.buffer.write(Uint8List(framer.capacity));

      FrameBorrowedView? captured;
      framer.add([9], (f) {
        captured = f;
        expect(f.toOwnedBytes(), isNotEmpty);
      });

      expect(captured, isNotNull);
      expect(() => captured!.toOwnedBytes(), throwsStateError);
    });

    test('FramerBorrowed drain path throws stall when chunk fills buffer', () {
      final framer =
          FramerBorrowedBytes(_BorrowedStallingCodec(), capacity: 16);
      expect(
        () => framer.add(Uint8List(framer.capacity), (_) {}),
        throwsA(isA<CodecStalledError>()),
      );
    });

    test('FramerBorrowed close finalizes and emits owned frame', () {
      final codec = _BorrowedFinalizeCodec();
      final framer = FramerBorrowedBytes(codec, capacity: 16);
      framer.add([1, 2, 3], (_) {});

      final out = <Uint8List>[];
      framer.close((f) => out.add(f.toOwnedBytes()));

      expect(out, [
        [1, 2, 3],
      ]);
    });

    test('FramerBorrowed close handles trailing bytes policy', () {
      final pending = _BorrowedPendingCodec();
      final a = FramerBorrowedBytes(pending, capacity: 16);
      expect(() => a.close((_) {}), throwsFormatException);

      final b = FramerBorrowedBytes(_BorrowedPendingCodec(), capacity: 16);
      expect(
        () => b.close((_) {}, allowTrailingBytesAtEof: true),
        returnsNormally,
      );
    });
  });

  group('Stream extension error choreography', () {
    test('decodeFramesPush forwards source errors', () async {
      final stream = Stream<List<int>>.error(StateError('boom'));
      await expectLater(
        stream.decodeFramesPush(DelimiterCodec('|'.codeUnitAt(0))).toList(),
        throwsStateError,
      );
    });

    test('decodeFramesPush pause/resume delegates to upstream subscription',
        () async {
      final c = StreamController<List<int>>();
      final out = <String>[];

      final sub = c.stream
          .decodeFramesPush(DelimiterCodec('|'.codeUnitAt(0)))
          .listen((f) => out.add(String.fromCharCodes(f)));

      sub.pause();
      await Future<void>.delayed(Duration.zero);
      sub.resume();

      c.add(Uint8List.fromList('a|b|'.codeUnits));
      await c.close();
      await sub.asFuture<void>();

      expect(out, ['a', 'b']);
    });

    test('decodeFramesInto forwards source errors', () async {
      final stream = Stream<List<int>>.error(StateError('boom'));
      await expectLater(
        stream.decodeFramesInto(DelimiterCodec('|'.codeUnitAt(0)), (_) {}),
        throwsStateError,
      );
    });

    test('decodeFramesIntoPooled uses default pool and completes', () async {
      final out = <String>[];
      await Stream<List<int>>.fromIterable([
        Uint8List.fromList('x|y|'.codeUnits),
      ]).decodeFramesIntoPooled(
        DelimiterCodec('|'.codeUnitAt(0)),
        (frame) {
          out.add(String.fromCharCodes(frame.bytesView));
          frame.release();
        },
      );

      expect(out, ['x', 'y']);
    });

    test('decodeFramesIntoPooled surfaces callback/source/onDone errors',
        () async {
      final codec = DelimiterCodec('|'.codeUnitAt(0));

      await expectLater(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList('x|'.codeUnits),
        ]).decodeFramesIntoPooled(
          codec,
          (_) => throw StateError('callback failed'),
        ),
        throwsStateError,
      );

      await expectLater(
        Stream<List<int>>.error(StateError('source failed'))
            .decodeFramesIntoPooled(
          DelimiterCodec('|'.codeUnitAt(0)),
          (_) {},
        ),
        throwsStateError,
      );

      await expectLater(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList([1, 2, 3]),
        ]).decodeFramesIntoPooled(
          _BorrowedPendingCodec(),
          (_) {},
        ),
        throwsFormatException,
      );
    });

    test('decodeFramesIntoBorrowed surfaces callback/source/onDone errors',
        () async {
      await expectLater(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList([1]),
        ]).decodeFramesIntoBorrowed(
          _BorrowedOneByteCodec(),
          (_) => throw StateError('callback failed'),
        ),
        throwsStateError,
      );

      await expectLater(
        Stream<List<int>>.error(StateError('source failed'))
            .decodeFramesIntoBorrowed(
          _BorrowedOneByteCodec(),
          (_) {},
        ),
        throwsStateError,
      );

      await expectLater(
        Stream<List<int>>.fromIterable([
          Uint8List.fromList([1]),
        ]).decodeFramesIntoBorrowed(
          _BorrowedPendingCodec(),
          (_) {},
        ),
        throwsFormatException,
      );
    });
  });

  group('Transformer/map and constructor guards', () {
    test('FramerTransformer.single works for one binding', () async {
      final t = FramerTransformer<String>.single(
        DelimiterCodec('|'.codeUnitAt(0)).map(String.fromCharCodes),
      );

      final out = await Stream<List<int>>.fromIterable([
        Uint8List.fromList('hello|'.codeUnits),
      ]).transform(t).toList();

      expect(out, ['hello']);
    });

    test('FrameCodecX.map non-finalizable path', () async {
      final codec = DelimiterCodec('|'.codeUnitAt(0)).map(String.fromCharCodes);
      final out = await Stream<List<int>>.fromIterable([
        Uint8List.fromList('a|bb|'.codeUnits),
      ]).decodeFrames(codec).toList();
      expect(out, ['a', 'bb']);
    });

    test('constructor argument guards across codecs', () {
      expect(() => DelimiterCodec(-1), throwsRangeError);
      expect(() => DelimiterCodec(10, maxFrameSize: 0), throwsArgumentError);

      expect(() => DelimiterSequenceCodec([]), throwsArgumentError);
      expect(() => DelimiterSequenceCodec([13], maxFrameSize: 0),
          throwsArgumentError);

      expect(() => CrlfLineCodec(maxLineLength: 0), throwsArgumentError);

      expect(() => LengthPrefixedCodec.u32be(maxFrameSize: 0),
          throwsArgumentError);
      expect(() => LengthPrefixedCodec.varint32(maxFrameSize: 0),
          throwsArgumentError);

      expect(() => ContentLengthCodec(maxBodySize: 0), throwsArgumentError);
      expect(() => ContentLengthCodec(maxHeaderLineLength: 0),
          throwsArgumentError);
      expect(() => ContentLengthCodec(maxHeaderLines: 0), throwsArgumentError);
      expect(() => ContentLengthCodec(maxHeaderBytes: 0), throwsArgumentError);

      expect(() => GrpcMessageCodec(maxMessageSize: 0), throwsArgumentError);

      expect(() => SseCodec(maxLineLength: 0), throwsArgumentError);
      expect(() => SseCodec(maxEventSize: 0), throwsArgumentError);

      expect(() => WebSocketFrameCodec(maxFrameSize: 0), throwsArgumentError);
    });
  });
}
