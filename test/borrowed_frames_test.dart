import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:framer/unsafe.dart';
import 'package:test/test.dart';

void main() {
  test('decodeFramesIntoBorrowed delivers frames (DelimiterCodec)', () async {
    final bytes = Uint8List.fromList('a|bb|ccc|'.codeUnits);
    final stream = Stream<Uint8List>.fromIterable([bytes]);
    final codec = DelimiterCodec('|'.codeUnitAt(0));

    final out = <String>[];
    await stream.decodeFramesIntoBorrowed(codec, (f) {
      out.add(String.fromCharCodes(f.toOwnedBytes()));
    });

    expect(out, ['a', 'bb', 'ccc']);
  });

  test('borrowed frames can wrap into two segments', () async {
    // Force head near the end so the next frame wraps.
    final codec = DelimiterCodec('|'.codeUnitAt(0));
    final stream = Stream<Uint8List>.fromIterable([
      // Consume 15 bytes total (14 body + 1 delimiter) so the next write wraps
      // in a 16-byte ring buffer (RingBuffer has a minimum capacity of 16).
      Uint8List.fromList('123456789ABCDE|'.codeUnits),
      Uint8List.fromList('abc|'.codeUnits),
    ]);

    final frames = <String>[];
    final wrapped = <bool>[];
    await stream.decodeFramesIntoBorrowed(
      codec,
      (f) {
        wrapped.add(f.secondLength != 0);
        // Snapshot for assertions; do NOT retain borrowed views in real code.
        frames.add(String.fromCharCodes(f.toOwnedBytes()));
      },
      capacity: 16,
    );

    expect(frames, ['123456789ABCDE', 'abc']);
    expect(wrapped, [false, true]);
  });

  test('decodeFramesIntoBorrowed delivers frames (LengthPrefixedCodec)',
      () async {
    Uint8List u32be(int n) => Uint8List.fromList([
          (n >> 24) & 0xFF,
          (n >> 16) & 0xFF,
          (n >> 8) & 0xFF,
          n & 0xFF,
        ]);

    final payload1 = Uint8List.fromList([1, 2, 3]);
    final payload2 = Uint8List.fromList([9, 8]);
    final wire = Uint8List.fromList([
      ...u32be(payload1.length),
      ...payload1,
      ...u32be(payload2.length),
      ...payload2,
    ]);

    final stream = Stream<Uint8List>.fromIterable([
      Uint8List.sublistView(wire, 0, 3),
      Uint8List.sublistView(wire, 3),
    ]);

    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 1024);
    final out = <Uint8List>[];

    await stream.decodeFramesIntoBorrowed(codec, (f) {
      out.add(f.toOwnedBytes());
    });

    expect(out.length, 2);
    expect(out[0], payload1);
    expect(out[1], payload2);
  });
}
