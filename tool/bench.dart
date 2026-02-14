import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/extra.dart';
import 'package:framer/framer.dart';
import 'package:framer/unsafe.dart';

Iterable<Uint8List> chunk(Uint8List data,
    {required int max, required int seed}) sync* {
  final r = math.Random(seed);
  var i = 0;
  while (i < data.length) {
    final n = math.min(data.length - i, 1 + r.nextInt(max));
    yield Uint8List.sublistView(data, i, i + n);
    i += n;
  }
}

int _intArg(List<String> args, String name, int fallback) {
  final prefix = '--$name=';
  for (final a in args) {
    if (a.startsWith(prefix)) {
      return int.parse(a.substring(prefix.length));
    }
  }
  return fallback;
}

bool _flag(List<String> args, String name) => args.contains('--$name');

Uint8List _makeDelimiterData({
  required int frames,
  required int payloadLen,
  required int delimiter,
}) {
  final totalLen = frames * (payloadLen + 1);
  final data = Uint8List(totalLen);
  var o = 0;
  for (var i = 0; i < frames; i++) {
    for (var j = 0; j < payloadLen; j++) {
      data[o++] = (i + j) & 0xFF;
    }
    data[o++] = delimiter;
  }
  return data;
}

Uint8List _makeLengthPrefixedData({
  required int frames,
  required int payloadLen,
}) {
  Uint8List u32be(int n) => Uint8List.fromList([
        (n >> 24) & 0xFF,
        (n >> 16) & 0xFF,
        (n >> 8) & 0xFF,
        n & 0xFF,
      ]);

  final totalLen = frames * (4 + payloadLen);
  final data = Uint8List(totalLen);
  var o = 0;
  for (var i = 0; i < frames; i++) {
    data.setRange(o, o + 4, u32be(payloadLen));
    o += 4;
    for (var j = 0; j < payloadLen; j++) {
      data[o++] = (i + j) & 0xFF;
    }
  }
  return data;
}

Uint8List _makeSseData({
  required int events,
  required int dataLines,
  required int lineLen,
  bool crlf = false,
}) {
  final eol = crlf ? '\r\n' : '\n';
  final sb = StringBuffer();
  for (var i = 0; i < events; i++) {
    sb.write('event: tick');
    sb.write(eol);
    sb.write('id: ');
    sb.write(i);
    sb.write(eol);
    for (var l = 0; l < dataLines; l++) {
      sb.write('data: ');
      for (var j = 0; j < lineLen; j++) {
        sb.writeCharCode(0x61 + ((i + l + j) % 26));
      }
      sb.write(eol);
    }
    sb.write(eol);
  }
  return Uint8List.fromList(sb.toString().codeUnits);
}

Future<void> _bench(
  String name,
  Future<int> Function() run, {
  int warmup = 1,
  int minMillis = 200,
  int maxRuns = 1000000,
}) async {
  for (var i = 0; i < warmup; i++) {
    await run();
  }
  final sw = Stopwatch()..start();
  var bytes = 0;
  var runs = 0;
  while (sw.elapsedMilliseconds < minMillis && runs < maxRuns) {
    bytes += await run();
    runs++;
  }
  sw.stop();

  final mb = bytes / (1024 * 1024);
  final sec = sw.elapsedMicroseconds / 1e6;
  final rate = sec == 0 ? double.infinity : mb / sec;
  print('${name.padRight(26)} ${rate.toStringAsFixed(1)} MiB/s '
      '(${mb.toStringAsFixed(2)} MiB in ${sec.toStringAsFixed(3)}s, '
      'runs=$runs)');
}

Future<int> _runDelimiterFramer(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);

  var sum = 0;
  await for (final f in stream.decodeFrames(codec, capacity: capacity)) {
    sum += f.length;
  }
  return sum;
}

Future<int> _runDelimiterFramerPush(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
  required bool sync,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);

  var sum = 0;
  await for (final f in stream.decodeFramesPush(
    codec,
    capacity: capacity,
    sync: sync,
  )) {
    sum += f.length;
  }
  return sum;
}

Future<int> _runDelimiterInto(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);

  var sum = 0;
  await stream.decodeFramesInto(
    codec,
    (f) => sum += f.length,
    capacity: capacity,
  );
  return sum;
}

Future<int> _runDelimiterIntoBorrowed(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);

  var sum = 0;
  await stream.decodeFramesIntoBorrowed(
    codec,
    (f) => sum += f.length,
    capacity: capacity,
  );
  return sum;
}

Future<int> _runDelimiterIntoPooled(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);
  final pool = SimpleBufferPool();

  var sum = 0;
  await stream.decodeFramesIntoPooled(
    codec,
    (f) {
      sum += f.length;
      f.release();
    },
    capacity: capacity,
    pool: pool,
  );
  return sum;
}

int _runDelimiterRawFramer(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) {
  final framer = Framer<Uint8List>(
    DelimiterCodec(delimiter, maxFrameSize: 1 << 20),
    capacity: capacity,
  );

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    framer.add(c, (f) => sum += f.length);
  }
  framer.close((f) => sum += f.length, allowTrailingBytesAtEof: true);
  return sum;
}

int _runDelimiterSyncRingBuffer(
  Uint8List data, {
  required int delimiter,
  required int capacity,
  required int chunkMax,
  required int seed,
}) {
  final rb = RingBuffer(capacity);
  final codec = DelimiterCodec(delimiter, maxFrameSize: 1 << 20);

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    var off = 0;
    while (off < c.length) {
      final wrote = rb.write(c, off, c.length - off);
      if (wrote == 0) {
        // Buffer full; force codec to make progress.
        final f = codec.tryDecode(rb);
        if (f == null) {
          throw StateError('Codec stalled in sync benchmark.');
        }
        sum += f.length;
      } else {
        off += wrote;
      }
    }

    while (true) {
      final f = codec.tryDecode(rb);
      if (f == null) break;
      sum += f.length;
    }
  }

  while (true) {
    final f = codec.tryDecode(rb);
    if (f == null) break;
    sum += f.length;
  }

  return sum;
}

Future<int> _runDelimiterNaiveBytesBuilder(
  Uint8List data, {
  required int delimiter,
  required int chunkMax,
  required int seed,
}) async {
  // Intentionally naive baseline (matches common "BytesBuilder + scan + rebuild").
  // This tends to go quadratic under adversarial chunking.
  final b = BytesBuilder(copy: true);
  var sum = 0;
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  await for (final c in stream) {
    b.add(c);
    while (true) {
      final all = b.toBytes(); // copy (does not clear)
      final idx = all.indexOf(delimiter);
      if (idx < 0) break;
      if (idx != 0) {
        final out = Uint8List(idx);
        out.setRange(0, idx, all);
        sum += out.length;
      }
      b.clear();
      if (idx + 1 < all.length) {
        b.add(Uint8List.sublistView(all, idx + 1));
      }
    }
  }
  return sum;
}

Future<int> _runLengthPrefixedFramer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);
  var sum = 0;
  await for (final f in stream.decodeFrames(codec, capacity: capacity)) {
    sum += f.length;
  }
  return sum;
}

Future<int> _runLengthPrefixedFramerPush(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
  required bool sync,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);

  var sum = 0;
  await for (final f in stream.decodeFramesPush(
    codec,
    capacity: capacity,
    sync: sync,
  )) {
    sum += f.length;
  }
  return sum;
}

Future<int> _runLengthPrefixedInto(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);

  var sum = 0;
  await stream.decodeFramesInto(
    codec,
    (f) => sum += f.length,
    capacity: capacity,
  );
  return sum;
}

Future<int> _runLengthPrefixedIntoBorrowed(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);

  var sum = 0;
  await stream.decodeFramesIntoBorrowed(
    codec,
    (f) => sum += f.length,
    capacity: capacity,
  );
  return sum;
}

Future<int> _runLengthPrefixedIntoPooled(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);
  final pool = SimpleBufferPool();

  var sum = 0;
  await stream.decodeFramesIntoPooled(
    codec,
    (f) {
      sum += f.length;
      f.release();
    },
    capacity: capacity,
    pool: pool,
  );
  return sum;
}

int _runLengthPrefixedRawFramer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) {
  final framer = Framer<Uint8List>(
    LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize),
    capacity: capacity,
  );

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    framer.add(c, (f) => sum += f.length);
  }
  framer.close((f) => sum += f.length, allowTrailingBytesAtEof: true);
  return sum;
}

int _runLengthPrefixedSyncRingBuffer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required int maxFrameSize,
}) {
  final rb = RingBuffer(capacity);
  final codec = LengthPrefixedCodec.u32be(maxFrameSize: maxFrameSize);

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    var off = 0;
    while (off < c.length) {
      final wrote = rb.write(c, off, c.length - off);
      if (wrote == 0) {
        final f = codec.tryDecode(rb);
        if (f == null) {
          throw StateError('Codec stalled in sync benchmark.');
        }
        sum += f.length;
      } else {
        off += wrote;
      }
    }

    while (true) {
      final f = codec.tryDecode(rb);
      if (f == null) break;
      sum += f.length;
    }
  }

  while (true) {
    final f = codec.tryDecode(rb);
    if (f == null) break;
    sum += f.length;
  }

  return sum;
}

Future<int> _runSseFramer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = SseCodec(maxLineLength: 1 << 20, maxEventSize: 1 << 22);

  var sum = 0;
  await for (final e in stream.decodeFrames(codec, capacity: capacity)) {
    sum += e.data.length;
  }
  return sum;
}

Future<int> _runSseFramerPush(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
  required bool sync,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = SseCodec(maxLineLength: 1 << 20, maxEventSize: 1 << 22);

  var sum = 0;
  await for (final e in stream.decodeFramesPush(
    codec,
    capacity: capacity,
    sync: sync,
  )) {
    sum += e.data.length;
  }
  return sum;
}

Future<int> _runSseInto(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
}) async {
  final stream = Stream<Uint8List>.fromIterable(
    chunk(data, max: chunkMax, seed: seed),
  );
  final codec = SseCodec(maxLineLength: 1 << 20, maxEventSize: 1 << 22);

  var sum = 0;
  await stream.decodeFramesInto(
    codec,
    (e) => sum += e.data.length,
    capacity: capacity,
  );
  return sum;
}

int _runSseRawFramer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
}) {
  final framer = Framer<SseEvent>(
    SseCodec(maxLineLength: 1 << 20, maxEventSize: 1 << 22),
    capacity: capacity,
  );

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    framer.add(c, (e) => sum += e.data.length);
  }
  framer.close((e) => sum += e.data.length, allowTrailingBytesAtEof: true);
  return sum;
}

int _runSseSyncRingBuffer(
  Uint8List data, {
  required int capacity,
  required int chunkMax,
  required int seed,
}) {
  final rb = RingBuffer(capacity);
  final codec = SseCodec(maxLineLength: 1 << 20, maxEventSize: 1 << 22);

  var sum = 0;
  for (final c in chunk(data, max: chunkMax, seed: seed)) {
    var off = 0;
    while (off < c.length) {
      final wrote = rb.write(c, off, c.length - off);
      if (wrote == 0) {
        final e = codec.tryDecode(rb);
        if (e == null) {
          throw StateError('Codec stalled in sync benchmark.');
        }
        sum += e.data.length;
      } else {
        off += wrote;
      }
    }

    while (true) {
      final e = codec.tryDecode(rb);
      if (e == null) break;
      sum += e.data.length;
    }
  }

  while (true) {
    final e = codec.tryDecode(rb);
    if (e == null) break;
    sum += e.data.length;
  }

  return sum;
}

Future<void> main(List<String> args) async {
  final frames = _intArg(args, 'frames', 20000);
  final payloadLen = _intArg(args, 'payload', 64);
  final capacity = _intArg(args, 'capacity', 64 * 1024);
  final chunkMax = _intArg(args, 'chunkMax', 17);
  final seed = _intArg(args, 'seed', 42);
  final minMillis = _intArg(args, 'minMs', 200);
  final includeNaive = _flag(args, 'baseline');
  final syncController = _flag(args, 'sync');

  const delimiter = 0x0A;

  print('framer benchmark (Dart VM)');
  print('  frames=$frames payload=$payloadLen capacity=$capacity '
      'chunkMax=$chunkMax seed=$seed baseline=$includeNaive minMs=$minMillis');
  print('');

  final delimiterData = _makeDelimiterData(
    frames: frames,
    payloadLen: payloadLen,
    delimiter: delimiter,
  );

  await _bench(
    'Delimiter (framer)',
    () => _runDelimiterFramer(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    syncController ? 'Delimiter (fast sync)' : 'Delimiter (push)',
    () => _runDelimiterFramerPush(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      sync: syncController,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'Delimiter (into)',
    () => _runDelimiterInto(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'Delimiter (borrowed into)',
    () => _runDelimiterIntoBorrowed(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'Delimiter (pooled)',
    () => _runDelimiterIntoPooled(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'Delimiter (raw framer)',
    () async => _runDelimiterRawFramer(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'Delimiter (sync rb)',
    () async => _runDelimiterSyncRingBuffer(
      delimiterData,
      delimiter: delimiter,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  if (includeNaive) {
    await _bench(
      'Delimiter (BytesBuilder)',
      () => _runDelimiterNaiveBytesBuilder(
        delimiterData,
        delimiter: delimiter,
        chunkMax: chunkMax,
        seed: seed,
      ),
      warmup: 0,
      minMillis: minMillis,
    );
  }

  final lpData =
      _makeLengthPrefixedData(frames: frames, payloadLen: payloadLen);
  await _bench(
    'U32BE (framer)',
    () => _runLengthPrefixedFramer(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  await _bench(
    syncController ? 'U32BE (fast sync)' : 'U32BE (push)',
    () => _runLengthPrefixedFramerPush(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
      sync: syncController,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'U32BE (into)',
    () => _runLengthPrefixedInto(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'U32BE (borrowed into)',
    () => _runLengthPrefixedIntoBorrowed(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'U32BE (pooled)',
    () => _runLengthPrefixedIntoPooled(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'U32BE (raw framer)',
    () async => _runLengthPrefixedRawFramer(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'U32BE (sync rb)',
    () async => _runLengthPrefixedSyncRingBuffer(
      lpData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      maxFrameSize: payloadLen + 16,
    ),
    minMillis: minMillis,
  );

  final sseData = _makeSseData(
    events: math.max(1, frames ~/ 50),
    dataLines: 2,
    lineLen: math.max(8, payloadLen ~/ 2),
    crlf: true,
  );
  await _bench(
    'SSE (framer)',
    () => _runSseFramer(
      sseData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    syncController ? 'SSE (fast sync)' : 'SSE (push)',
    () => _runSseFramerPush(
      sseData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
      sync: syncController,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'SSE (into)',
    () => _runSseInto(
      sseData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'SSE (raw framer)',
    () async => _runSseRawFramer(
      sseData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );

  await _bench(
    'SSE (sync rb)',
    () async => _runSseSyncRingBuffer(
      sseData,
      capacity: capacity,
      chunkMax: chunkMax,
      seed: seed,
    ),
    minMillis: minMillis,
  );
}

// @MacBook-Pro framer %  dart run tool/bench.dart --frames=20000 --payload=64 --chunkMax=8192 --baseline --minMs=300
// framer benchmark (Dart VM)
//   frames=20000 payload=64 capacity=65536 chunkMax=8192 seed=42 baseline=true minMs=300

// Delimiter (framer)         96.8 MiB/s (29.18 MiB in 0.302s, runs=24)
// Delimiter (push)           127.0 MiB/s (38.91 MiB in 0.306s, runs=32)
// Delimiter (into)           520.3 MiB/s (156.86 MiB in 0.301s, runs=129)
// Delimiter (raw framer)     530.3 MiB/s (159.29 MiB in 0.300s, runs=131)
// Delimiter (sync rb)        562.4 MiB/s (170.23 MiB in 0.303s, runs=140)
// Delimiter (BytesBuilder)   70.4 MiB/s (21.89 MiB in 0.311s, runs=18)
// U32BE (framer)             143.8 MiB/s (43.95 MiB in 0.306s, runs=36)
// U32BE (push)               189.9 MiB/s (57.37 MiB in 0.302s, runs=47)
// U32BE (into)               1334.3 MiB/s (401.61 MiB in 0.301s, runs=329)
// U32BE (raw framer)         1377.9 MiB/s (413.82 MiB in 0.300s, runs=339)
// U32BE (sync rb)            1608.0 MiB/s (483.40 MiB in 0.301s, runs=396)
// SSE (framer)               45.8 MiB/s (13.76 MiB in 0.300s, runs=555)
// SSE (push)                 51.0 MiB/s (15.32 MiB in 0.300s, runs=618)
// SSE (into)                 69.1 MiB/s (20.75 MiB in 0.300s, runs=837)
// SSE (raw framer)           70.3 MiB/s (21.10 MiB in 0.300s, runs=851)
// SSE (sync rb)              70.6 MiB/s (21.18 MiB in 0.300s, runs=854)
// @MacBook-Pro framer %
// @MacBook-Pro framer %  dart compile exe tool/bench.dart -o tool/bench_aot
// Generated: /Users//framer/tool/bench_aot
// @MacBook-Pro framer %  ./tool/bench_aot --frames=20000 --payload=64 --chunkMax=1 --baseline --minMs=300
// framer benchmark (Dart VM)
//   frames=20000 payload=64 capacity=65536 chunkMax=1 seed=42 baseline=true minMs=300

// Delimiter (framer)         1.7 MiB/s (1.22 MiB in 0.727s, runs=1)
// Delimiter (push)           5.6 MiB/s (2.43 MiB in 0.431s, runs=2)
// Delimiter (into)           6.7 MiB/s (2.43 MiB in 0.365s, runs=2)
// Delimiter (raw framer)     11.1 MiB/s (3.65 MiB in 0.329s, runs=3)
// Delimiter (sync rb)        11.9 MiB/s (3.65 MiB in 0.307s, runs=3)
// Delimiter (BytesBuilder)   2.3 MiB/s (1.22 MiB in 0.525s, runs=1)
// U32BE (framer)             1.6 MiB/s (1.22 MiB in 0.765s, runs=1)
// U32BE (push)               5.8 MiB/s (2.44 MiB in 0.423s, runs=2)
// U32BE (into)               6.5 MiB/s (2.44 MiB in 0.374s, runs=2)
// U32BE (raw framer)         10.4 MiB/s (3.66 MiB in 0.352s, runs=3)
// U32BE (sync rb)            11.1 MiB/s (3.66 MiB in 0.331s, runs=3)
// SSE (framer)               1.1 MiB/s (0.32 MiB in 0.306s, runs=13)
// SSE (push)                 3.6 MiB/s (1.09 MiB in 0.302s, runs=44)
// SSE (into)                 4.0 MiB/s (1.21 MiB in 0.303s, runs=49)
// SSE (raw framer)           5.6 MiB/s (1.69 MiB in 0.302s, runs=68)
// SSE (sync rb)              6.5 MiB/s (1.96 MiB in 0.302s, runs=79)
// @MacBook-Pro framer %  ./tool/bench_aot --frames=20000 --payload=64 --chunkMax=8192 --baseline --minMs=300
// framer benchmark (Dart VM)
//   frames=20000 payload=64 capacity=65536 chunkMax=8192 seed=42 baseline=true minMs=300

// Delimiter (framer)         110.1 MiB/s (34.05 MiB in 0.309s, runs=28)
// Delimiter (push)           134.6 MiB/s (41.34 MiB in 0.307s, runs=34)
// Delimiter (into)           698.6 MiB/s (210.36 MiB in 0.301s, runs=173)
// Delimiter (raw framer)     707.1 MiB/s (212.79 MiB in 0.301s, runs=175)
// Delimiter (sync rb)        678.1 MiB/s (204.28 MiB in 0.301s, runs=168)
// Delimiter (BytesBuilder)   82.3 MiB/s (25.53 MiB in 0.310s, runs=21)
// U32BE (framer)             157.6 MiB/s (47.61 MiB in 0.302s, runs=39)
// U32BE (push)               191.8 MiB/s (58.59 MiB in 0.305s, runs=48)
// U32BE (into)               1990.3 MiB/s (598.14 MiB in 0.301s, runs=490)
// U32BE (raw framer)         2062.2 MiB/s (618.90 MiB in 0.300s, runs=507)
// U32BE (sync rb)            2237.0 MiB/s (671.39 MiB in 0.300s, runs=550)
// SSE (framer)               51.5 MiB/s (15.45 MiB in 0.300s, runs=623)
// SSE (push)                 56.5 MiB/s (16.96 MiB in 0.300s, runs=684)
// SSE (into)                 75.8 MiB/s (22.76 MiB in 0.300s, runs=918)
// SSE (raw framer)           77.0 MiB/s (23.11 MiB in 0.300s, runs=932)
// SSE (sync rb)              77.8 MiB/s (23.36 MiB in 0.300s, runs=942)
