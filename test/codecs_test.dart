import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

import 'codec_test_harness.dart';

Uint8List _u32be(int n) => Uint8List.fromList([
      (n >> 24) & 0xFF,
      (n >> 16) & 0xFF,
      (n >> 8) & 0xFF,
      n & 0xFF,
    ]);

Uint8List _varint32(int n) {
  final out = <int>[];
  var v = n;
  while (true) {
    final b = v & 0x7F;
    v >>= 7;
    if (v == 0) {
      out.add(b);
      break;
    } else {
      out.add(b | 0x80);
    }
  }
  return Uint8List.fromList(out);
}

Iterable<Uint8List> _chunk(Uint8List data, {int max = 7, int seed = 1}) sync* {
  final r = math.Random(seed);
  var i = 0;
  while (i < data.length) {
    final n = math.min(data.length - i, 1 + r.nextInt(max));
    yield Uint8List.sublistView(data, i, i + n);
    i += n;
  }
}

final class _StallingCodec implements FrameCodec<int> {
  @override
  int? tryDecode(RingBuffer rb) => null;

  @override
  bool get hasPending => false;
}

final class _NeedsTwoBytesCodec implements FrameCodec<int> {
  @override
  int? tryDecode(RingBuffer rb) {
    if (rb.length < 2) return null;
    final a = rb.readByte();
    final b = rb.readByte();
    assert(a >= 0 && b >= 0);
    return a + b;
  }

  @override
  bool get hasPending => false;
}

void main() {
  test('DelimiterCodec decodes frames', () async {
    final bytes = Uint8List.fromList('abc|def||ghi|'.codeUnits);
    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 3, seed: 9));

    final codec = DelimiterCodec('|'.codeUnitAt(0), maxFrameSize: 1024);

    final frames = <String>[];
    await for (final f in stream.decodeFrames(codec, capacity: 4)) {
      frames.add(String.fromCharCodes(f));
    }

    expect(frames, ['abc', 'def', '', 'ghi']);
  });

  test('DelimiterSequenceCodec decodes multi-byte delimiters', () async {
    final bytes = Uint8List.fromList(
      'abc\r\n\r\nxyz\r\n\r\n'.codeUnits,
    );
    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 2, seed: 7));

    final codec = DelimiterSequenceCodec(
      '\r\n\r\n'.codeUnits,
      maxFrameSize: 1024,
    );

    final frames = <String>[];
    await for (final f in stream.decodeFrames(codec, capacity: 8)) {
      frames.add(String.fromCharCodes(f));
    }

    expect(frames, ['abc', 'xyz']);
  });

  test('DelimiterSequenceCodec handles frames larger than capacity', () async {
    final payload =
        Uint8List.fromList(List<int>.generate(200, (i) => (i * 13) & 0xFF));
    final delim = Uint8List.fromList([0x0D, 0x0A, 0x0D, 0x0A]);
    final bytes = Uint8List.fromList([...payload, ...delim]);

    final harness = CodecTestHarness<Uint8List>(
      codec: DelimiterSequenceCodec(delim, maxFrameSize: 2048),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(bytes, chunkMax: 5, seed: 3);
    expect(frames.single, payload);
  });

  test('CrlfLineCodec strict=false accepts lone LF', () async {
    final bytes = Uint8List.fromList('hello\nworld\n'.codeUnits);
    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 3, seed: 11));

    final codec = CrlfLineCodec(strict: false);
    final out = <String>[];
    await for (final f in stream.decodeFrames(codec, capacity: 8)) {
      out.add(String.fromCharCodes(f));
    }

    expect(out, ['hello', 'world']);
  });

  test('LengthPrefixedCodec u32be', () async {
    final payload1 = Uint8List.fromList([1, 2, 3]);
    final payload2 = Uint8List.fromList([]);
    final payload3 =
        Uint8List.fromList(List<int>.generate(1000, (i) => i & 0xFF));

    final bytes = Uint8List.fromList([
      ..._u32be(payload1.length),
      ...payload1,
      ..._u32be(payload2.length),
      ...payload2,
      ..._u32be(payload3.length),
      ...payload3,
    ]);

    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 11, seed: 2));
    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 2000);

    final frames = <Uint8List>[];
    await for (final f in stream.decodeFrames(codec, capacity: 32)) {
      frames.add(f);
    }

    expect(frames.length, 3);
    expect(frames[0], payload1);
    expect(frames[1], payload2);
    expect(frames[2], payload3);
  });

  test('LengthPrefixedCodec varint32', () async {
    final payload =
        Uint8List.fromList(List<int>.generate(5000, (i) => (i * 31) & 0xFF));
    final bytes = Uint8List.fromList([
      ..._varint32(payload.length),
      ...payload,
    ]);

    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 5, seed: 77));
    final codec = LengthPrefixedCodec.varint32(maxFrameSize: 10000);

    final out = <Uint8List>[];
    await for (final f in stream.decodeFrames(codec, capacity: 64)) {
      out.add(f);
    }

    expect(out.single, payload);
  });

  test('WebSocketFrameCodec masked frame', () async {
    final payload = Uint8List.fromList([10, 20, 30, 40, 50, 60, 70]);

    final mask = [1, 2, 3, 4];
    final maskedPayload = Uint8List(payload.length);
    for (var i = 0; i < payload.length; i++) {
      maskedPayload[i] = payload[i] ^ mask[i & 3];
    }

    final raw = Uint8List.fromList([
      0x82,
      0x80 | payload.length,
      ...mask,
      ...maskedPayload,
    ]);

    final stream = Stream<Uint8List>.fromIterable(_chunk(raw, max: 2, seed: 5));
    final codec = WebSocketFrameCodec(maxFrameSize: 1024, requireMask: true);

    final frames = <WebSocketFrame>[];
    await for (final f in stream.decodeFrames(codec, capacity: 8)) {
      frames.add(f);
    }

    expect(frames.length, 1);
    expect(frames.single.opcode, 0x2);
    expect(frames.single.payload, payload);
  });

  test('WebSocketFrameCodec handles extended length (126)', () async {
    final payload =
        Uint8List.fromList(List<int>.generate(126, (i) => i & 0xFF));

    final mask = [1, 2, 3, 4];
    final maskedPayload = Uint8List(payload.length);
    for (var i = 0; i < payload.length; i++) {
      maskedPayload[i] = payload[i] ^ mask[i & 3];
    }

    final raw = Uint8List.fromList([
      0x82, // FIN=1, opcode=binary
      0x80 | 126, // masked + 16-bit length
      0x00,
      0x7E, // 126
      ...mask,
      ...maskedPayload,
    ]);

    final stream =
        Stream<Uint8List>.fromIterable(_chunk(raw, max: 3, seed: 31));
    final codec = WebSocketFrameCodec(maxFrameSize: 1024, requireMask: true);

    final frames = await stream.decodeFrames(codec, capacity: 16).toList();
    expect(frames, hasLength(1));
    expect(frames.single.payload, payload);
  });

  test('WebSocketFrameCodec handles extended length (127)', () async {
    // Use a length that still fits within maxFrameSize to ensure this path
    // is exercised without tripping the guard.
    const len = 256;
    final payload =
        Uint8List.fromList(List<int>.generate(len, (i) => (i * 7) & 0xFF));

    final mask = [9, 8, 7, 6];
    final maskedPayload = Uint8List(payload.length);
    for (var i = 0; i < payload.length; i++) {
      maskedPayload[i] = payload[i] ^ mask[i & 3];
    }

    // 64-bit big-endian length. MSB must be 0.
    final raw = Uint8List.fromList([
      0x82,
      0x80 | 127,
      0x00,
      0x00,
      0x00,
      0x00,
      0x00,
      0x00,
      0x01,
      0x00, // 256
      ...mask,
      ...maskedPayload,
    ]);

    final stream =
        Stream<Uint8List>.fromIterable(_chunk(raw, max: 4, seed: 41));
    final codec = WebSocketFrameCodec(maxFrameSize: 512, requireMask: true);

    final frames = await stream.decodeFrames(codec, capacity: 32).toList();
    expect(frames, hasLength(1));
    expect(frames.single.payload, payload);
  });

  test('decodeFrames detects stalled codec', () async {
    final bytes = Uint8List.fromList(
      List<int>.generate(32, (i) => (i + 1) & 0xFF),
    );
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.sublistView(bytes, 0, 16),
      Uint8List.sublistView(bytes, 16, 32),
    ]);

    final codec = _StallingCodec();

    await expectLater(
      stream.decodeFrames(codec, capacity: 16).toList(),
      throwsA(isA<StateError>()),
    );
  });

  test('decodeFramesPush detects stalled codec', () async {
    final bytes = Uint8List.fromList(
      List<int>.generate(32, (i) => (i + 1) & 0xFF),
    );
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.sublistView(bytes, 0, 16),
      Uint8List.sublistView(bytes, 16, 32),
    ]);

    final codec = _StallingCodec();

    await expectLater(
      stream.decodeFramesPush(codec, capacity: 16).toList(),
      throwsA(isA<StateError>()),
    );
  });

  test('decodeFrames throws on pending codec state at EOF', () async {
    final bytes = _u32be(3); // length prefix only, no payload.
    final stream = Stream<Uint8List>.fromIterable([bytes]);
    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 10);

    await expectLater(
      stream.decodeFrames(codec, capacity: 8).toList(),
      throwsA(isA<FormatException>()),
    );
  });

  test('decodeFramesPush throws on pending codec state at EOF', () async {
    final bytes = _u32be(3); // length prefix only, no payload.
    final stream = Stream<Uint8List>.fromIterable([bytes]);
    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 10);

    await expectLater(
      stream.decodeFramesPush(codec, capacity: 8).toList(),
      throwsA(isA<FormatException>()),
    );
  });

  test('DelimiterCodec handles frame larger than capacity', () async {
    final payload =
        Uint8List.fromList(List<int>.generate(100, (i) => i & 0xFF));
    final bytes = Uint8List.fromList([...payload, 0x7C]); // '|'

    final harness = CodecTestHarness<Uint8List>(
      codec: DelimiterCodec(0x7C, maxFrameSize: 1024),
      capacity: 16,
    );

    final frames = await harness.decodeFromBytes(bytes, chunkMax: 5, seed: 9);
    expect(frames.length, 1);
    expect(frames.single, payload);
  });

  test('decodeFrames makes progress with tiny requested capacity', () async {
    // RingBuffer normalizes capacity to >= 16. Historically, decodeFrames used
    // the *requested* capacity for its progress guarantee, which could hang
    // when requested < 16.
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.fromList([1]),
      Uint8List.fromList([2]),
    ]);

    final framesFuture = stream
        .decodeFrames(_NeedsTwoBytesCodec(), capacity: 1)
        .toList()
        .timeout(const Duration(seconds: 2));

    await expectLater(framesFuture, completion([3]));
  });

  test('decodeFramesPush makes progress with tiny requested capacity',
      () async {
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.fromList([1]),
      Uint8List.fromList([2]),
    ]);

    final framesFuture = stream
        .decodeFramesPush(_NeedsTwoBytesCodec(), capacity: 1)
        .toList()
        .timeout(const Duration(seconds: 2));

    await expectLater(framesFuture, completion([3]));
  });

  test('decodeFramesInto decodes frames', () async {
    final bytes = Uint8List.fromList('a|bb|ccc|'.codeUnits);
    final stream =
        Stream<Uint8List>.fromIterable(_chunk(bytes, max: 2, seed: 123));

    final out = <String>[];
    await stream.decodeFramesInto(
      DelimiterCodec('|'.codeUnitAt(0)),
      (frame) => out.add(String.fromCharCodes(frame)),
      capacity: 4,
    );

    expect(out, ['a', 'bb', 'ccc']);
  });

  test('decodeFramesInto detects stalled codec', () async {
    final bytes = Uint8List.fromList(
      List<int>.generate(32, (i) => (i + 1) & 0xFF),
    );
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.sublistView(bytes, 0, 16),
      Uint8List.sublistView(bytes, 16, 32),
    ]);

    final codec = _StallingCodec();

    await expectLater(
      stream.decodeFramesInto(codec, (_) {}, capacity: 16),
      throwsA(isA<StateError>()),
    );
  });

  test('decodeFramesInto throws on pending codec state at EOF', () async {
    final bytes = _u32be(3); // length prefix only, no payload.
    final stream = Stream<Uint8List>.fromIterable([bytes]);
    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 10);

    await expectLater(
      stream.decodeFramesInto(codec, (_) {}, capacity: 8),
      throwsA(isA<FormatException>()),
    );
  });

  test('decodeFramesInto makes progress with tiny requested capacity',
      () async {
    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.fromList([1]),
      Uint8List.fromList([2]),
    ]);

    final out = <int>[];
    final f = stream
        .decodeFramesInto(
          _NeedsTwoBytesCodec(),
          out.add,
          capacity: 1,
        )
        .timeout(const Duration(seconds: 2));

    await expectLater(f, completes);
    expect(out, [3]);
  });
}
