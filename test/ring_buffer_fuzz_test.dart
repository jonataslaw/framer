import 'dart:collection';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

void main() {
  test('RingBuffer fuzz vs ListQueue<int>', () {
    const seeds = [1, 2, 3, 12345, 999999];
    const capacities = [16, 32, 64, 128];

    for (final cap in capacities) {
      for (final seed in seeds) {
        final rnd = math.Random(seed);
        final rb = RingBuffer(cap);
        final q = ListQueue<int>();

        void check() {
          expect(rb.length, q.length, reason: 'length mismatch');
          expect(rb.available, cap - q.length, reason: 'available mismatch');
          expect(rb.isEmpty, q.isEmpty);
          expect(rb.isFull, q.length == cap);

          final bytes = rb.toBytes();
          expect(bytes.length, q.length);
          var i = 0;
          for (final v in q) {
            expect(bytes[i++], v);
          }

          final s1 = rb.readableSpan;
          final s2 = rb.readableSpan2;
          expect(s1.length + s2.length, rb.length);
          final joined = Uint8List(rb.length);
          joined.setRange(0, s1.length, s1);
          joined.setRange(s1.length, s1.length + s2.length, s2);
          expect(joined, bytes);
        }

        for (var step = 0; step < 5000; step++) {
          final op = rnd.nextInt(10);

          switch (op) {
            case 0:
              final b = rnd.nextInt(256);
              final ok = rb.writeByte(b);
              if (ok) q.addLast(b);
              break;

            case 1:
              final got = rb.readByte();
              if (q.isEmpty) {
                expect(got, -1);
              } else {
                expect(got, q.removeFirst());
              }
              break;

            case 2:
              final len = rnd.nextInt(cap * 2);
              final src = Uint8List.fromList(
                List<int>.generate(len, (_) => rnd.nextInt(256)),
              );
              final wrote = rb.write(src);
              for (var i = 0; i < wrote; i++) {
                q.addLast(src[i]);
              }
              break;

            case 3:
              final len = rnd.nextInt(cap * 2);
              final dst = Uint8List(len);
              final got = rb.read(dst);
              for (var i = 0; i < got; i++) {
                expect(dst[i], q.removeFirst());
              }
              break;

            case 4:
              final idx = rnd.nextInt(cap + 5) - 2;
              final got = rb.peekAt(idx);
              if (idx < 0 || idx >= q.length) {
                expect(got, -1);
              } else {
                expect(got, q.elementAt(idx));
              }
              break;

            case 5:
              final n = rnd.nextInt(cap * 2);
              final skipped = rb.skip(n);
              for (var i = 0; i < skipped; i++) {
                q.removeFirst();
              }
              break;

            case 6:
              if (rb.available == 0) break;
              final toWrite = 1 + rnd.nextInt(rb.available);
              var remaining = toWrite;
              var srcOff = 0;
              final src = Uint8List.fromList(
                List<int>.generate(toWrite, (_) => rnd.nextInt(256)),
              );

              final w1 = rb.writableSpan;
              final n1 = remaining < w1.length ? remaining : w1.length;
              if (n1 != 0) {
                w1.setRange(0, n1, src, srcOff);
                remaining -= n1;
                srcOff += n1;
              }

              if (remaining != 0) {
                final w2 = rb.writableSpan2;
                final n2 = remaining < w2.length ? remaining : w2.length;
                w2.setRange(0, n2, src, srcOff);
                remaining -= n2;
                srcOff += n2;
              }

              expect(remaining, 0);
              rb.advanceWrite(toWrite);

              for (var i = 0; i < toWrite; i++) {
                q.addLast(src[i]);
              }
              break;

            case 7:
              if (q.isEmpty) break;
              final n = 1 + rnd.nextInt(q.length);
              rb.advanceRead(n);
              for (var i = 0; i < n; i++) {
                q.removeFirst();
              }
              break;

            case 8:
              final needle = rnd.nextInt(256);
              final idxQ = q.toList().indexOf(needle);
              expect(rb.indexOf(needle), idxQ);
              break;

            case 9:
              final delim = rnd.nextInt(256);
              final idx = q.toList().indexOf(delim);
              final out = rb.readUntil(delim);
              if (idx < 0) {
                expect(out, isNull);
              } else {
                expect(out, isNotNull);
                expect(out!.length, idx + 1);
                for (var i = 0; i < idx + 1; i++) {
                  expect(out[i], q.removeFirst());
                }
              }
              break;
          }

          check();
        }
      }
    }
  });
}
