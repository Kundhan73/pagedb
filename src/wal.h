// Write-ahead log.
//
// An LSN is a byte position in one endless log, stored as segment files named
// by their first LSN. Each checkpoint starts a new segment, so old ones can be
// deleted whole.
#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <vector>

#include "page.h"

namespace pagedb {

enum class RecType : uint8_t {
  kUpdate = 1,   // one key changed in one leaf, by a transaction (undoable)
  kClr,          // the undo of an update: redone after a crash, never undone
  kImages,       // atomic set of whole-page images: a split or a merge
  kCommit,
  kEnd,          // rollback finished
  kCheckpoint,
};

struct RecHeader {
  uint32_t len;  // whole record
  uint32_t crc;  // of everything after this field
  Lsn lsn;       // guards against stale bytes that happen to have a valid crc
  Lsn prev;      // previous record of the same transaction
  uint64_t txn;
  RecType type;
  uint8_t pad[7];
};
static_assert(sizeof(RecHeader) == 40);

struct Record {
  RecHeader h;
  std::string body;
  Lsn end() const { return h.lsn + h.len; }
};

class Wal {
 public:
  static constexpr Lsn kFirstLsn = 8;  // 0 means "none"

  Wal(Fs* fs, bool sync) : fs_(fs), sync_(sync) {}

  void create();                 // fresh database
  void open_existing();          // before recovery reads the log
  void finish_recovery(Lsn end); // cut off the torn tail, resume appending

  Lsn append(RecType type, uint64_t txn, Lsn prev, std::string_view body);
  // Returns once the record at lsn is durable. Concurrent callers share one
  // sync (group commit).
  void flush(Lsn lsn);
  void flush_all();
  // The record at lsn, or nullopt if the log ends (or is torn) there.
  std::optional<Record> read(Lsn lsn);

  Lsn roll();                    // start a new segment; returns its first LSN
  void drop_before(Lsn lsn);     // delete segments not needed from lsn on

  Lsn next_lsn();
  // After a failed write or sync the kernel may have dropped the data, so the
  // log cannot be trusted any more: refuse all further work.
  void poison() { failed_ = true; }
  void check() const { if (failed_) throw_failed(); }

  std::atomic<uint64_t> bytes{0}, syncs{0};

 private:
  struct Segment { Lsn start; std::shared_ptr<File> file; };
  static std::string name(Lsn start);
  [[noreturn]] static void throw_failed();
  void write_out(std::unique_lock<std::mutex>& lk, bool sync);
  void add_segment(Lsn start);

  Fs* fs_;
  bool sync_;
  std::atomic<bool> failed_{false};
  std::mutex mu_;
  std::condition_variable cv_;
  bool writing_ = false;  // a leader is doing I/O with mu_ released
  std::string buf_;       // [buf_start_, next_)
  Lsn buf_start_ = kFirstLsn, next_ = kFirstLsn, synced_ = kFirstLsn;
  std::vector<Segment> segs_;
};

}  // namespace pagedb
