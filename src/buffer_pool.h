// Fixed set of in-memory frames caching disk pages.
//
// Steal: a dirty page may be written out before its transaction commits (the
// log can undo it). No-force: commit does not write pages (the log can redo).
#pragma once

#include <atomic>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

#include "page.h"
#include "pagedb/db.h"
#include "wal.h"

namespace pagedb {

struct Frame {
  char* data = nullptr;
  PageId id = kNoPage;
  int pins = 0;                    // guarded by the shard mutex
  std::atomic<bool> dirty{false};
  std::shared_mutex latch;         // protects the contents of a leaf
};

// Picks which frame to reuse. Indexes are local to one shard.
class Replacer {
 public:
  virtual ~Replacer() = default;
  virtual void touch(size_t frame) = 0;
  virtual size_t victim(const std::vector<Frame*>& frames) = 0;  // npos if all are pinned
  static constexpr size_t npos = ~size_t(0);
  static std::unique_ptr<Replacer> make(Eviction policy, size_t frames);
};

class BufferPool;

// A pinned page. While pinned, the page cannot be evicted.
class PageRef {
 public:
  PageRef() = default;
  PageRef(BufferPool* pool, Frame* f) : pool_(pool), f_(f) {}
  PageRef(PageRef&& o) noexcept : pool_(o.pool_), f_(o.f_) { o.f_ = nullptr; }
  PageRef& operator=(PageRef&& o) noexcept {
    if (this != &o) {
      release();
      pool_ = o.pool_;
      f_ = o.f_;
      o.f_ = nullptr;
    }
    return *this;
  }
  ~PageRef() { release(); }

  Page page() const { return Page(f_->data); }
  PageId id() const { return f_->id; }
  std::shared_mutex& latch() const { return f_->latch; }
  void mark_dirty(Lsn lsn) const {
    page().h().lsn = lsn;
    f_->dirty.store(true, std::memory_order_relaxed);
  }
  explicit operator bool() const { return f_ != nullptr; }

 private:
  void release();
  BufferPool* pool_ = nullptr;
  Frame* f_ = nullptr;
};

class BufferPool {
 public:
  BufferPool(File* file, Wal* wal, size_t pages, Eviction policy);

  PageRef fetch(PageId id) { return get(id, kMustBeValid); }
  // For a page about to be overwritten completely: skips the disk read.
  PageRef create(PageId id) { return get(id, kNoRead); }
  // Recovery: a torn or never-written page comes back zeroed, with lsn 0.
  PageRef fetch_for_redo(PageId id) { return get(id, kZeroIfInvalid); }

  // Write out every dirty page. The caller guarantees there are no writers.
  void flush_all();

  std::atomic<uint64_t> hits{0}, misses{0}, evictions{0}, writes{0};

 private:
  friend class PageRef;
  enum ReadMode { kMustBeValid, kNoRead, kZeroIfInvalid };
  struct Shard {
    std::mutex mu;
    std::vector<Frame*> frames;
    std::unordered_map<PageId, size_t> table;
    std::unique_ptr<Replacer> replacer;
  };
  PageRef get(PageId id, ReadMode mode);
  void write_page(Frame* f);
  Shard& shard(PageId id) { return shards_[id % shards_.size()]; }

  File* file_;
  Wal* wal_;
  std::unique_ptr<char[], void (*)(void*)> memory_;
  std::vector<Frame> frames_;
  std::vector<Shard> shards_;
};

}  // namespace pagedb
