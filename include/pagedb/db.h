// pagedb: an embedded, transactional key-value storage engine.
//
//   auto db = pagedb::DB::open("mydb");
//   auto txn = db->begin();
//   txn->put("k", "v");
//   txn->commit();              // durable once this returns
//
// A DB may be shared between threads; a Transaction belongs to one thread.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace pagedb {

class Fs;

constexpr size_t kMaxKey = 255;
constexpr size_t kMaxValue = 700;  // four cells always fit in a page

enum class Eviction { kLru, kClock };

struct Options {
  size_t pool_pages = 4096;  // 16 MiB of 4 KiB pages
  Eviction eviction = Eviction::kClock;
  bool sync = true;                      // false: commits may be lost on power failure
  uint64_t checkpoint_bytes = 64 << 20;  // log volume between checkpoints
  std::shared_ptr<Fs> fs;                // tests inject a simulated disk here
};

struct Error : std::runtime_error { using runtime_error::runtime_error; };
struct IoError : Error { using Error::Error; };
struct Corruption : Error { using Error::Error; };
// The transaction was chosen as a deadlock victim and has been rolled back.
struct Deadlock : Error { using Error::Error; };

struct Stats {
  uint64_t pool_hits, pool_misses, evictions, page_writes;
  uint64_t wal_bytes, wal_syncs, checkpoints, deadlocks;
  uint64_t recovered_records, recovered_undone_txns;
  uint32_t pages, free_pages, height;
};

class DB;

// Serializable, via strict two-phase locking. Destroying an unfinished
// transaction rolls it back.
class Transaction {
 public:
  ~Transaction();
  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  // for_update takes the write lock at once; use it for read-modify-write.
  std::optional<std::string> get(std::string_view key, bool for_update = false);
  void put(std::string_view key, std::string_view value);
  bool del(std::string_view key);  // false if the key was absent
  // Visits lo <= key < hi in order; an empty hi means "to the end". Return
  // false from the visitor to stop. Locks the whole tree against writers.
  using Visitor = std::function<bool(std::string_view key, std::string_view value)>;
  void scan(std::string_view lo, std::string_view hi, const Visitor& visit);

  void commit();
  void abort();
  bool active() const { return state_ != nullptr; }

  struct State;

 private:
  friend class DB;
  Transaction(DB* db, std::shared_ptr<State> s) : db_(db), state_(std::move(s)) {}
  void lock(std::string_view resource, int mode);
  DB* db_;
  std::shared_ptr<State> state_;
};

class DB {
 public:
  // Opens or creates the database, running crash recovery if needed.
  static std::unique_ptr<DB> open(const std::string& dir, Options options = {});
  ~DB();  // checkpoints on a clean close

  std::unique_ptr<Transaction> begin();
  // Runs fn in a transaction and commits, retrying if it loses a deadlock.
  void run(const std::function<void(Transaction&)>& fn);

  void checkpoint();
  Stats stats();
  void verify();  // walks the whole tree; throws Corruption if inconsistent

 private:
  friend class Transaction;
  struct Impl;
  explicit DB(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace pagedb
