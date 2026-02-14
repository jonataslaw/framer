import 'dart:typed_data';

import 'package:framer/extra.dart';
import 'package:framer/framer.dart';
import 'package:test/test.dart';

final class _TestPool implements BufferPool {
  final List<Uint8List> released = <Uint8List>[];

  @override
  Uint8List rent(int minCapacity) {
    if (released.isNotEmpty) {
      final b = released.removeLast();
      if (b.length >= minCapacity) return b;
    }
    return Uint8List(minCapacity);
  }

  @override
  void release(Uint8List buffer) {
    released.add(buffer);
  }
}

void main() {
  test('decodeFramesIntoPooled copies bytes correctly', () async {
    final bytes = Uint8List.fromList('a|bb|ccc|'.codeUnits);
    final stream = Stream<Uint8List>.fromIterable([bytes]);
    final codec = DelimiterCodec('|'.codeUnitAt(0));

    final out = <String>[];
    final pool = _TestPool();

    await stream.decodeFramesIntoPooled(codec, (f) {
      out.add(String.fromCharCodes(f.bytesView));
      f.release();
    }, pool: pool);

    expect(out, ['a', 'bb', 'ccc']);
  });

  test('pooled buffers can be reused when released', () async {
    Uint8List u32be(int n) => Uint8List.fromList([
          (n >> 24) & 0xFF,
          (n >> 16) & 0xFF,
          (n >> 8) & 0xFF,
          n & 0xFF,
        ]);

    final payload = Uint8List.fromList(List<int>.generate(64, (i) => i & 0xFF));
    final wire = Uint8List.fromList([
      ...u32be(payload.length),
      ...payload,
      ...u32be(payload.length),
      ...payload,
    ]);

    final stream = Stream<Uint8List>.fromIterable([wire]);
    final codec = LengthPrefixedCodec.u32be(maxFrameSize: 1024);
    final pool = _TestPool();

    final bufs = <Uint8List>[];
    await stream.decodeFramesIntoPooled(codec, (f) {
      bufs.add(f.buffer);
      f.release();
    }, pool: pool);

    expect(bufs.length, 2);
    // Same capacity and released immediately => reuse is very likely with this pool.
    expect(identical(bufs[0], bufs[1]), isTrue);
  });
}
