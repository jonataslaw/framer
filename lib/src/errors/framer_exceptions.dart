// Errors/exceptions thrown by `framer` drivers and built-in codecs.
//
// These are optional to catch, but provide a typed surface so applications can
// distinguish policy limits from malformed inputs and internal codec stalls.

/// Marker interface for exceptions thrown by this package.
abstract interface class FramerException implements Exception {}

/// Marker interface for errors thrown by this package.
abstract interface class FramerError implements Error {}

/// Thrown when a codec returns `null` without making progress while the buffer
/// is full.
///
/// This indicates one of:
/// - capacity is too small for the protocol,
/// - a max-frame-size limit is larger than capacity,
/// - the codec violates the spill/drain contract (bug).
final class CodecStalledError extends StateError implements FramerError {
  CodecStalledError([String? message])
      : super(
          message ??
              'FrameCodec stalled with a full buffer. '
                  'Increase capacity, enforce maxFrameSize <= capacity, '
                  'or spill/drain bytes while returning null.',
        );
}

/// Thrown when an input is malformed.
///
/// This extends [FormatException] for backwards compatibility with callers that
/// already catch/expect `FormatException`.
final class MalformedFrameException extends FormatException
    implements FramerException {
  const MalformedFrameException(super.message);
}

/// Thrown when a decoded frame would exceed a configured maximum size.
///
/// This extends [FormatException] for backwards compatibility with callers that
/// already catch/expect `FormatException`.
final class FrameTooLargeException extends FormatException
    implements FramerException {
  const FrameTooLargeException(super.message);
}
