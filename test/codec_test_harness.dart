import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';

/// Utility to fuzz codecs with adversarial chunking.
final class CodecTestHarness<T> {
  CodecTestHarness({
    required this.codec,
    this.capacity = 64,
  });

  final FrameCodec<T> codec;
  final int capacity;

  /// Decode frames from [data] using random chunking.
  Future<List<T>> decodeFromBytes(
    Uint8List data, {
    int chunkMax = 7,
    int seed = 1,
  }) async {
    final stream = Stream<Uint8List>.fromIterable(
      _chunk(data, max: chunkMax, seed: seed),
    );

    final out = <T>[];
    await for (final f in stream.decodeFrames(
      codec,
      capacity: capacity,
    )) {
      out.add(f);
    }
    return out;
  }

  Iterable<Uint8List> _chunk(
    Uint8List data, {
    int max = 7,
    int seed = 1,
  }) sync* {
    final r = math.Random(seed);
    var i = 0;
    while (i < data.length) {
      final n = math.min(data.length - i, 1 + r.nextInt(max));
      yield Uint8List.sublistView(data, i, i + n);
      i += n;
    }
  }
}
