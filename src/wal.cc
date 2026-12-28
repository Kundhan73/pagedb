#include "wal.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>

#include "pagedb/db.h"

namespace pagedb {

constexpr size_t kBufferLimit = 1 << 20;
constexpr uint32_t kMaxRecord = 1 << 24;

std::string Wal::name(Lsn start) {
  char b[32];
  std::snprintf(b, sizeof b, "wal-%016llx", static_cast<unsigned long long>(start));
  return b;
}

void Wal::throw_failed() { throw IoError("database stopped after an earlier I/O error; reopen it to recover"); }

void Wal::add_segment(Lsn start) {
  segs_.push_back({start, fs_->open(name(start), true)});
  fs_->sync_dir();
}

void Wal::create() {
  for (auto& f : fs_->list())
    if (f.rfind("wal-", 0) == 0) fs_->remove(f);
  add_segment(kFirstLsn);
}

void Wal::open_existing() {
  for (auto& f : fs_->list())
    if (f.rfind("wal-", 0) == 0)
      segs_.push_back({std::strtoull(f.c_str() + 4, nullptr, 16), fs_->open(f, false)});
  std::sort(segs_.begin(), segs_.end(), [](auto& a, auto& b) { return a.start < b.start; });
  if (segs_.empty()) throw Corruption("no log segments");
  // Nothing is buffered: make read() go to the files.
  buf_start_ = next_ = ~Lsn(0);
}

void Wal::finish_recovery(Lsn end) {
  std::lock_guard lk(mu_);
  if (segs_.back().start > end) throw Corruption("hole in the log");
  // Later appends must not be followed by leftovers of the torn tail.
  segs_.back().file->truncate(end - segs_.back().start);
  segs_.back().file->sync();
  buf_start_ = next_ = synced_ = end;
}

Lsn Wal::append(RecType type, uint64_t txn, Lsn prev, std::string_view body) {
  check();
  RecHeader h{};
  h.len = uint32_t(sizeof h + body.size());
  h.prev = prev;
  h.txn = txn;
  h.type = type;
  uint32_t body_crc = crc32c(body.data(), body.size());

  std::unique_lock lk(mu_);
  h.lsn = next_;
  h.crc = crc32c(reinterpret_cast<char*>(&h) + 8, sizeof h - 8, body_crc);
  buf_.append(reinterpret_cast<char*>(&h), sizeof h);
  buf_.append(body);
  next_ += h.len;
  bytes += h.len;
  if (buf_.size() > kBufferLimit && !writing_) write_out(lk, false);
  return h.lsn;
}

// Become the leader: write the whole buffer with the mutex released, so other
// threads keep appending to a new buffer meanwhile.
void Wal::write_out(std::unique_lock<std::mutex>& lk, bool sync) {
  std::string out;
  out.swap(buf_);
  Lsn start = buf_start_, end = next_;
  buf_start_ = next_;
  auto seg = segs_.back();
  writing_ = true;
  lk.unlock();
  try {
    if (!out.empty()) seg.file->write(start - seg.start, out.data(), out.size());
    if (sync && sync_) {
      seg.file->sync();
      syncs++;
    }
  } catch (...) {
    poison();
    lk.lock();
    writing_ = false;
    cv_.notify_all();
    throw;
  }
  lk.lock();
  writing_ = false;
  if (sync) synced_ = end;
  cv_.notify_all();
}

void Wal::flush(Lsn lsn) {
  std::unique_lock lk(mu_);
  while (synced_ <= lsn) {
    check();
    if (writing_) cv_.wait(lk);  // the next leader will cover us
    else write_out(lk, true);
  }
}

void Wal::flush_all() {
  std::unique_lock lk(mu_);
  Lsn target = next_;
  while (synced_ < target) {
    check();
    if (writing_) cv_.wait(lk);
    else write_out(lk, true);
  }
}

std::optional<Record> Wal::read(Lsn lsn) {
  std::unique_lock lk(mu_);
  cv_.wait(lk, [&] { return !writing_; });
  Record r;
  if (lsn >= buf_start_) {
    if (lsn >= next_) return std::nullopt;
    const char* p = buf_.data() + (lsn - buf_start_);
    std::memcpy(&r.h, p, sizeof r.h);
    r.body.assign(p + sizeof r.h, r.h.len - sizeof r.h);
    return r;
  }
  // The last segment starting at or before lsn. Segments are never removed
  // while a transaction may still need them.
  auto it = std::upper_bound(segs_.begin(), segs_.end(), lsn,
                             [](Lsn l, auto& s) { return l < s.start; });
  if (it == segs_.begin()) return std::nullopt;
  auto seg = *--it;
  lk.unlock();

  uint64_t off = lsn - seg.start;
  if (seg.file->read(off, &r.h, sizeof r.h) != sizeof r.h) return std::nullopt;
  if (r.h.lsn != lsn || r.h.len < sizeof r.h || r.h.len > kMaxRecord) return std::nullopt;
  r.body.resize(r.h.len - sizeof r.h);
  if (seg.file->read(off + sizeof r.h, r.body.data(), r.body.size()) != r.body.size())
    return std::nullopt;
  uint32_t crc = crc32c(r.body.data(), r.body.size());
  crc = crc32c(reinterpret_cast<char*>(&r.h) + 8, sizeof r.h - 8, crc);
  if (crc != r.h.crc) return std::nullopt;
  return r;
}

Lsn Wal::roll() {
  flush_all();  // later syncs only reach the new segment's file
  std::unique_lock lk(mu_);
  cv_.wait(lk, [&] { return !writing_; });
  if (!buf_.empty()) write_out(lk, true);
  // Reuse a segment that is still empty, as after a crash right here.
  if (segs_.back().start != next_) add_segment(next_);
  return next_;
}

void Wal::drop_before(Lsn lsn) {
  std::unique_lock lk(mu_);
  while (segs_.size() > 1 && segs_[1].start <= lsn) {
    fs_->remove(name(segs_[0].start));
    segs_.erase(segs_.begin());
  }
}

Lsn Wal::next_lsn() {
  std::lock_guard lk(mu_);
  return next_;
}

}  // namespace pagedb
