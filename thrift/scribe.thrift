/**
 * scribe-rs Thrift interface
 *
 * Compatible in spirit and wire shape with the original Facebook Scribe.
 * Protocol: TBinaryProtocol + TFramedTransport (same as classic Scribe).
 *
 * Original reference:
 *   https://github.com/facebookarchive/scribe
 */

include "fb303.thrift"

namespace rs scribe_thrift
namespace cpp scribe.thrift
namespace java com.facebook.scribe.thrift
namespace py scribe.thrift
namespace php scribe

/**
 * Result of a Log call.
 * OK        — accepted (written or buffered)
 * TRY_LATER — server overloaded / primary down; client should retry
 */
enum ResultCode {
  OK = 0,
  TRY_LATER = 1
}

/**
 * A single log line. Matches the original Scribe LogEntry.
 */
struct LogEntry {
  1: string category,
  2: string message
}

/**
 * Scribe service — same method name and shape as the original.
 */
service Scribe extends fb303.FacebookService {
  /**
   * Send a batch of log entries.
   * Returns OK if the server accepted them (including into the buffer).
   * Returns TRY_LATER if the server could not accept more data.
   */
  ResultCode Log(1: list<LogEntry> messages)
}
