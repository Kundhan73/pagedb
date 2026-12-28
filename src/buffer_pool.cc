#include "buffer_pool.h"

#include <algorithm>
#include <cstdlib>

namespace pagedb {
namespace {

// Exact LRU: a list ordered by last use.
class LruReplacer : public Replacer {
 public:
  explicit LruReplacer(size_t n) {
    for (size_t i = 0; i < n; i++) pos_.push_back(order_.insert(order_.end(), i));
  }
  void touch(size_t f) override { order_.splice(order_.end(), order_, pos_[f]); }
  size_t victim(const std::vector<Frame*>& frames) override {
    for (size_t f : order_)
      if (frames[f]->pins == 0) return f;
    return npos;
  }

 private:
  std::list<size_t> order_;
  std::vector<std::list<size_t>::iterator> pos_;
};

// CLOCK: one reference bit per frame. A touch only sets a bit; the hand
// clears bits as it sweeps and takes the first frame found clear.
class ClockReplacer : public Replacer {
 public:
  explicit ClockReplacer(size_t n) : ref_(n) {}
  void touch(size_t f) override { ref_[f] = 1; }
  size_t victim(const std::vector<Frame*>& frames) override {
    for (size_t step = 0; step < 2 * ref_.size(); step++) {
      size_t f = hand_;
      hand_ = (hand_ + 1) % ref_.size();
      if (frames[f]->pins) continue;
      if (!ref_[f]) return f;
      ref_[f] = 0;
    }
    return npos;
  }

 private:
  std::vector<char> ref_;
  size_t hand_ = 0;
};

}  // namespace

std::unique_ptr<Replacer> Replacer::make(Eviction policy, size_t n) {
  if (policy == Eviction::kLru) return std::make_unique<LruReplacer>(n);
  return std::make_unique<ClockReplacer>(n);
}

void PageRef::release() {
  if (!f_) return;
  auto& s = pool_->shard(f_->id);
  std::lock_guard lk(s.mu);
  f_->pins--;
  f_ = nullptr;
}

BufferPool::BufferPool(File* file, Wal* wal, size_t pages, Eviction policy)
    : file_(file),
      wal_(wal),
      memory_(static_cast<char*>(std::aligned_alloc(kPageSize, std::max<size_t>(pages, 64) * kPageSize)),
              std::free),
      frames_(std::max<size_t>(pages, 64)),
      // Shards keep a miss from blocking the whole pool. At least 64 frames
      // each, so one operation's pins can never exhaust a shard.
      shards_(std::clamp<size_t>(frames_.size() / 64, 1, 16)) {
  if (!memory_) throw std::bad_alloc();
  for (size_t i = 0; i < frames_.size(); i++) {
    frames_[i].data = memory_.get() + i * kPageSize;
    shards_[i % shards_.size()].frames.push_back(&frames_[i]);
  }
  for (auto& s : shards_) s.replacer = Replacer::make(policy, s.frames.size());
}

void BufferPool::write_page(Frame* f) {
  Page p(f->data);
  wal_->flush(p.h().lsn);  // the write-ahead rule: log first, then the page
  p.seal();
  file_->write(uint64_t(f->id) * kPageSize, f->data, kPageSize);
  f->dirty = false;
  writes++;
}

PageRef BufferPool::get(PageId id, ReadMode mode) {
  Shard& s = shard(id);
  std::lock_guard lk(s.mu);
  if (auto it = s.table.find(id); it != s.table.end()) {
    Frame* f = s.frames[it->second];
    f->pins++;
    s.replacer->touch(it->second);
    hits.fetch_add(1, std::memory_order_relaxed);
    return PageRef(this, f);
  }

  size_t slot = s.replacer->victim(s.frames);
  if (slot == Replacer::npos) throw Error("buffer pool exhausted: every page is pinned");
  Frame* f = s.frames[slot];
  if (f->id != kNoPage) {
    if (f->dirty) write_page(f);  // on failure the frame stays as it was
    s.table.erase(f->id);
    f->id = kNoPage;
    evictions.fetch_add(1, std::memory_order_relaxed);
  }
  Page p(f->data);
  if (mode == kNoRead) {
    std::memset(f->data, 0, kPageSize);
  } else {
    misses.fetch_add(1, std::memory_order_relaxed);
    size_t n = file_->read(uint64_t(id) * kPageSize, f->data, kPageSize);
    if (n != kPageSize || !p.valid(id)) {
      if (mode == kMustBeValid)
        throw Corruption("page " + std::to_string(id) + " failed its checksum");
      std::memset(f->data, 0, kPageSize);
    }
  }
  f->id = id;
  f->pins = 1;
  s.table.emplace(id, slot);
  s.replacer->touch(slot);
  return PageRef(this, f);
}

void BufferPool::flush_all() {
  std::vector<Frame*> dirty;
  for (auto& s : shards_) {
    std::lock_guard lk(s.mu);
    for (Frame* f : s.frames)
      if (f->id != kNoPage && f->dirty) {
        f->pins++;  // concurrent readers must not evict it under us
        dirty.push_back(f);
      }
  }
  std::sort(dirty.begin(), dirty.end(), [](auto* a, auto* b) { return a->id < b->id; });
  std::vector<PageRef> refs;
  for (Frame* f : dirty) refs.emplace_back(this, f);
  for (Frame* f : dirty) write_page(f);
}

}  // namespace pagedb
