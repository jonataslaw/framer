# Contributing

Thanks for considering contributing!

## Development

### Prereqs

- Dart SDK (stable)

### Commands

- Format: `dart format .`
- Analyze: `dart analyze`
- Test: `dart test`
- Bench: `dart run tool/bench.dart`

## Adding a codec

- Implement `FrameCodec<T>`.
- Your codec must be incremental and must not spin:
  - Returning `null` is allowed even if you consumed bytes.
  - If you return `null` while the ring is full, you must have consumed/drained something.
- Add tests using `CodecTestHarness<T>` with adversarial chunking.
  - See [test/codec_test_harness.dart](test/codec_test_harness.dart).

## Submitting PRs

- Keep changes focused.
- Include tests for behavior changes.
- If you change performance-sensitive code, include a short benchmark note.
