import 'dart:async';
import 'dart:math' as math;

import '../buffer/byte_stream_reader.dart';
import '../frame/frame_codec.dart';
import '../frame/framer.dart';
import '../errors/framer_exceptions.dart';

extension FramingX on Stream<List<int>> {

  /// Decode frames from a chunked byte stream.
  ///
  /// Notes:
  /// - Codecs may be stateful; do not reuse one codec instance across streams.
  /// - On EOF with trailing buffered bytes that don't form a full frame,
  ///   this throws FormatException by default.
  Stream<T> decodeFrames<T>(
    FrameCodec<T> codec, {
    int capacity = 64 * 1024,
    bool allowTrailingBytesAtEof = false,
  }) async* {
    final r = ByteStreamReader(
      this,
      capacity: capacity,
    );

    try {
      while (true) {
        final before = r.length;
        final frame = codec.tryDecode(r.buffer);
        if (frame != null) {
          yield frame;
          continue;
        }

        if (r.buffer.isFull && r.length == before) {
          throw CodecStalledError();
        }

        final desired = math.min(r.buffer.capacity, r.length + 1);
        final ok = await r.fill(desired);

        if (!ok) {
          // Let the codec finalize (emit trailing frame at EOF).
          if (codec is FinalizableCodec<T>) {
            while (true) {
              final frame = codec.tryFinalize(r.buffer);
              if (frame == null) break;
              yield frame;
            }
          }

          if (allowTrailingBytesAtEof) break;

          if (r.length == 0 && !codec.hasPending) break;

          final pendingNote =
              codec.hasPending ? ' (codec has pending state)' : '';
          throw FormatException(
            'Truncated frame at EOF: ${r.length} trailing bytes buffered'
            '$pendingNote.',
          );
        }
      }
    } finally {
      await r.cancel();
    }
  }

  /// Decode frames using a push-based driver.
  ///
  /// This avoids `async*`/`StreamIterator` overhead and is typically faster for
  /// in-memory or very chatty streams (many small chunks). For I/O-bound
  /// sources, the difference is usually smaller.
  ///
  /// If [sync] is `true`, the returned stream may invoke listeners
  /// synchronously (higher throughput, but reentrancy risk).
  Stream<T> decodeFramesPush<T>(
    FrameCodec<T> codec, {
    int capacity = 64 * 1024,
    bool allowTrailingBytesAtEof = false,
    bool sync = false,
  }) {
    late final StreamController<T> controller;
    StreamSubscription<List<int>>? sub;

    final framer = Framer<T>(
      codec,
      capacity: capacity,
    );

    void fail(Object error, [StackTrace? st]) {
      if (controller.isClosed) return;
      controller.addError(error, st);
      controller.close();
      sub?.cancel();
    }

    controller = StreamController<T>(
      sync: sync,
      onListen: () {
        sub = listen(
          (chunk) {
            try {
              framer.add(chunk, controller.add);
            } catch (e, st) {
              fail(e, st);
            }
          },
          onError: (Object e, StackTrace st) {
            fail(e, st);
          },
          onDone: () {
            try {
              framer.close(
                controller.add,
                allowTrailingBytesAtEof: allowTrailingBytesAtEof,
              );
              controller.close();
            } catch (e, st) {
              fail(e, st);
            }
          },
          cancelOnError: false,
        );
      },
      onPause: () => sub?.pause(),
      onResume: () => sub?.resume(),
      onCancel: () => sub?.cancel(),
    );

    return controller.stream;
  }

  /// Decode frames and deliver them to [onFrame].
  ///
  /// This is the highest-throughput `Stream<List<int>>` integration point:
  /// it avoids `async*`/`yield` and does not allocate an output `Stream`.
  ///
  /// Behavior matches [decodeFrames] for stalling codecs and EOF/trailing bytes.
  Future<void> decodeFramesInto<T>(
    FrameCodec<T> codec,
    void Function(T frame) onFrame, {
    int capacity = 64 * 1024,
    bool allowTrailingBytesAtEof = false,
    bool cancelOnError = false,
  }) {
    final completer = Completer<void>();
    final framer = Framer<T>(
      codec,
      capacity: capacity,
    );

    StreamSubscription<List<int>>? sub;

    void finishError(Object error, [StackTrace? st]) {
      if (completer.isCompleted) return;
      completer.completeError(error, st);
      sub?.cancel();
    }

    sub = listen(
      (chunk) {
        if (completer.isCompleted) return;
        try {
          framer.add(chunk, onFrame);
        } catch (e, st) {
          finishError(e, st);
        }
      },
      onError: (Object e, StackTrace st) {
        finishError(e, st);
      },
      onDone: () {
        if (completer.isCompleted) return;
        try {
          framer.close(
            onFrame,
            allowTrailingBytesAtEof: allowTrailingBytesAtEof,
          );
          completer.complete();
        } catch (e, st) {
          finishError(e, st);
        }
      },
      cancelOnError: cancelOnError,
    );

    return completer.future;
  }
}
