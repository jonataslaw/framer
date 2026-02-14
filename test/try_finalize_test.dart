import 'dart:typed_data';

import 'package:framer/framer.dart';
import 'package:test/test.dart';

/// A codec that emits delimiter-separated frames but also emits the final
/// trailing segment at EOF via tryFinalize (like JSON Lines without a trailing
/// newline).
final class EofAwareDelimiterCodec
    with FinalizableCodec<Uint8List>
    implements FrameCodec<Uint8List> {
  EofAwareDelimiterCodec(this.delimiter);

  final int delimiter;
  final _acc = <int>[];

  @override
  bool get hasPending => _acc.isNotEmpty;

  @override
  Uint8List? tryDecode(RingBuffer rb) {
    while (rb.length > 0) {
      final b = rb.readByte();
      if (b == delimiter) {
        final out = Uint8List.fromList(_acc);
        _acc.clear();
        return out;
      }
      _acc.add(b);
    }
    return null;
  }

  @override
  Uint8List? tryFinalize(RingBuffer rb) {
    // Drain any remaining ring buffer bytes into accumulator.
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
  group('tryFinalize (EOF hook)', () {
    test('emits final segment at EOF via decodeFrames', () async {
      // "abc\ndef" — no trailing newline, so "def" would normally be lost.
      final bytes = Uint8List.fromList('abc\ndef'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec = EofAwareDelimiterCodec(0x0A);
      final frames = <String>[];
      await for (final f in stream.decodeFrames(codec, capacity: 32)) {
        frames.add(String.fromCharCodes(f));
      }

      expect(frames, ['abc', 'def']);
    });

    test('emits final segment at EOF via decodeFramesPush', () async {
      final bytes = Uint8List.fromList('abc\ndef'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec = EofAwareDelimiterCodec(0x0A);
      final frames = <String>[];
      await for (final f in stream.decodeFramesPush(codec, capacity: 32)) {
        frames.add(String.fromCharCodes(f));
      }

      expect(frames, ['abc', 'def']);
    });

    test('emits final segment at EOF via decodeFramesInto', () async {
      final bytes = Uint8List.fromList('abc\ndef'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec = EofAwareDelimiterCodec(0x0A);
      final frames = <String>[];
      await stream.decodeFramesInto(
        codec,
        (f) => frames.add(String.fromCharCodes(f)),
        capacity: 32,
      );

      expect(frames, ['abc', 'def']);
    });

    test('emits final segment at EOF via Framer', () {
      final bytes = Uint8List.fromList('abc\ndef'.codeUnits);
      final codec = EofAwareDelimiterCodec(0x0A);
      final framer = Framer(codec, capacity: 32);

      final frames = <String>[];
      framer.add(bytes, (f) => frames.add(String.fromCharCodes(f)));
      framer.close((f) => frames.add(String.fromCharCodes(f)));

      expect(frames, ['abc', 'def']);
    });

    test('tryFinalize not called when stream ends cleanly', () async {
      // "abc\ndef\n" — trailing newline, so standard decoding gets both.
      final bytes = Uint8List.fromList('abc\ndef\n'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec = EofAwareDelimiterCodec(0x0A);
      final frames = <String>[];
      await for (final f in stream.decodeFrames(codec, capacity: 32)) {
        frames.add(String.fromCharCodes(f));
      }

      expect(frames, ['abc', 'def']);
    });

    test('non-finalizable codec ignores EOF hook', () async {
      // Built-in codecs do not mix in FinalizableCodec, so drivers skip
      // tryFinalize entirely — clean EOF still works.
      final bytes = Uint8List.fromList('hello\n'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec = DelimiterCodec(0x0A);
      final frames = <String>[];
      await for (final f in stream.decodeFrames(codec, capacity: 32)) {
        frames.add(String.fromCharCodes(f));
      }

      expect(frames, ['hello']);
    });

    test('map codec forwards tryFinalize', () async {
      final bytes = Uint8List.fromList('abc\ndef'.codeUnits);
      final stream = Stream<Uint8List>.fromIterable([bytes]);

      final codec =
          EofAwareDelimiterCodec(0x0A).map((b) => String.fromCharCodes(b));
      final frames = await stream.decodeFrames(codec, capacity: 32).toList();

      expect(frames, ['abc', 'def']);
    });
  });
}
