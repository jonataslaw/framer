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

Uint8List _grpcHeader(int len, {bool compressed = false}) =>
    Uint8List.fromList([
      compressed ? 1 : 0,
      (len >> 24) & 0xFF,
      (len >> 16) & 0xFF,
      (len >> 8) & 0xFF,
      len & 0xFF,
    ]);

void main() {
  group('empty frame (zero-length payload)', () {
    test('GrpcMessageCodec decodes empty payload without allocation', () async {
      final wire = _grpcHeader(0);

      final frames = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(GrpcMessageCodec())
          .toList();

      expect(frames, hasLength(1));
      expect(frames.single.compressed, isFalse);
      expect(frames.single.payload, isEmpty);
      expect(frames.single.payload.length, 0);
    });

    test('GrpcMessageCodec decodes empty compressed payload', () async {
      final wire = _grpcHeader(0, compressed: true);

      final frames = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(GrpcMessageCodec())
          .toList();

      expect(frames.single.compressed, isTrue);
      expect(frames.single.payload, isEmpty);
    });

    test('GrpcMessageCodec decodes empty then non-empty back-to-back',
        () async {
      final payload = Uint8List.fromList([1, 2, 3]);
      final wire = Uint8List.fromList([
        ..._grpcHeader(0),
        ..._grpcHeader(payload.length),
        ...payload,
      ]);

      final harness = CodecTestHarness<GrpcMessage>(
        codec: GrpcMessageCodec(),
        capacity: 16,
      );
      final frames = await harness.decodeFromBytes(wire, chunkMax: 3, seed: 42);

      expect(frames, hasLength(2));
      expect(frames[0].payload, isEmpty);
      expect(frames[1].payload, payload);
    });

    test('LengthPrefixedCodec u32be decodes empty frame', () async {
      final wire = Uint8List.fromList([
        ..._u32be(0),
        ..._u32be(3),
        1,
        2,
        3,
      ]);

      final harness = CodecTestHarness<Uint8List>(
        codec: LengthPrefixedCodec.u32be(maxFrameSize: 1024),
        capacity: 16,
      );
      final frames = await harness.decodeFromBytes(wire, chunkMax: 2, seed: 7);

      expect(frames, hasLength(2));
      expect(frames[0], isEmpty);
      expect(frames[1], [1, 2, 3]);
    });

    test('LengthPrefixedCodec varint32 decodes empty frame', () async {
      final wire = Uint8List.fromList([
        ..._varint32(0),
        ..._varint32(2),
        0xAA,
        0xBB,
      ]);

      final harness = CodecTestHarness<Uint8List>(
        codec: LengthPrefixedCodec.varint32(maxFrameSize: 1024),
        capacity: 16,
      );
      final frames = await harness.decodeFromBytes(wire, chunkMax: 2, seed: 13);

      expect(frames, hasLength(2));
      expect(frames[0], isEmpty);
      expect(frames[1], [0xAA, 0xBB]);
    });

    test('WebSocketFrameCodec decodes empty ping frame', () async {
      // Unmasked ping with 0-length payload: FIN=1, opcode=0x9, mask=0, len=0
      final wire = Uint8List.fromList([0x89, 0x00]);

      final frames = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(WebSocketFrameCodec())
          .toList();

      expect(frames, hasLength(1));
      expect(frames.single.opcode, WebSocketFrame.opcodePing);
      expect(frames.single.fin, isTrue);
      expect(frames.single.payload, isEmpty);
    });

    test('WebSocketFrameCodec decodes empty pong frame', () async {
      // Unmasked pong with 0-length payload: FIN=1, opcode=0xA, mask=0, len=0
      final wire = Uint8List.fromList([0x8A, 0x00]);

      final frames = await Stream<Uint8List>.fromIterable([wire])
          .decodeFrames(WebSocketFrameCodec())
          .toList();

      expect(frames, hasLength(1));
      expect(frames.single.opcode, WebSocketFrame.opcodePong);
      expect(frames.single.payload, isEmpty);
    });

    test('WebSocketFrameCodec decodes multiple empty control frames', () async {
      // Two back-to-back empty pings
      final wire = Uint8List.fromList([
        0x89, 0x00, // ping
        0x8A, 0x00, // pong
        0x89, 0x00, // ping
      ]);

      final harness = CodecTestHarness<WebSocketFrame>(
        codec: WebSocketFrameCodec(),
        capacity: 16,
      );
      final frames = await harness.decodeFromBytes(wire, chunkMax: 1, seed: 1);

      expect(frames, hasLength(3));
      expect(frames[0].opcode, WebSocketFrame.opcodePing);
      expect(frames[1].opcode, WebSocketFrame.opcodePong);
      expect(frames[2].opcode, WebSocketFrame.opcodePing);
      for (final f in frames) {
        expect(f.payload, isEmpty);
      }
    });
  });
}
