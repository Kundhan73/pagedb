// A disk that behaves as badly as a real one is allowed to on power loss.
//
// Writes are visible at once but become durable only at sync(). A crash keeps
// a random subset of the unsynced 512-byte sectors, so writes can be lost,
// reordered, or torn in the middle of a page. Creates, renames and removes are
// likewise undone unless sync_dir() was called.
#pragma once

#include <algorithm>
#include <map>
#include <random>

#include "file.h"

struct SimCrash : std::runtime_error { SimCrash() : runtime_error("power loss") {} };

class SimFs : public pagedb::Fs {
  struct Op { bool trunc; uint64_t off; std::string data; };
  struct Inode { std::string durable, current; std::vector<Op> pending; };
  using Dir = std::map<std::string, std::shared_ptr<Inode>>;

  static void apply(std::string* s, uint64_t off, const char* p, size_t n) {
    if (s->size() < off + n) s->resize(off + n);
    std::copy(p, p + n, s->begin() + long(off));
  }

  class SimFile : public pagedb::File {
   public:
    SimFile(SimFs* fs, std::shared_ptr<Inode> i) : fs_(fs), i_(std::move(i)) {}
    size_t read(uint64_t off, void* buf, size_t n) override {
      fs_->check();
      if (off >= i_->current.size()) return 0;
      n = std::min<size_t>(n, i_->current.size() - off);
      std::copy_n(i_->current.data() + off, n, static_cast<char*>(buf));
      return n;
    }
    void write(uint64_t off, const void* buf, size_t n) override {
      fs_->check();
      auto p = static_cast<const char*>(buf);
      apply(&i_->current, off, p, n);
      i_->pending.push_back({false, off, std::string(p, n)});
      fs_->tick();  // a crash here may leave any part of this write behind
    }
    void sync() override {
      fs_->tick();
      i_->durable = i_->current;
      i_->pending.clear();
    }
    void truncate(uint64_t size) override {
      fs_->check();
      i_->current.resize(size);
      i_->pending.push_back({true, size, {}});
      fs_->tick();
    }
    uint64_t size() override { return i_->current.size(); }

   private:
    SimFs* fs_;
    std::shared_ptr<Inode> i_;
  };

 public:
  explicit SimFs(uint64_t seed) : rng_(seed) {}

  void crash_after(int ops) { countdown_ = ops; }  // negative: never
  bool crashed() const { return crashed_; }

  void reboot() {
    // Directory changes are journaled: some prefix of them survives.
    size_t keep = rng_() % (history_.size() + 1);
    cur_ = keep ? history_[keep - 1] : durable_;
    durable_ = cur_;
    history_.clear();
    unsigned odds = rng_() % 5;  // 0: lose everything unsynced ... 4: keep it all
    for (auto& [name, i] : cur_) {
      for (auto& op : i->pending) {
        if (op.trunc) {
          if (rng_() % 4 < odds) i->durable.resize(op.off);
          continue;
        }
        for (size_t p = 0; p < op.data.size();) {
          size_t n = std::min<size_t>(512 - (op.off + p) % 512, op.data.size() - p);
          if (rng_() % 4 < odds) apply(&i->durable, op.off + p, op.data.data() + p, n);
          p += n;
        }
      }
      i->pending.clear();
      i->current = i->durable;
    }
    crashed_ = false;
    countdown_ = -1;
  }

  std::shared_ptr<pagedb::File> open(const std::string& name, bool truncate) override {
    check();
    if (!cur_.count(name)) {
      cur_[name] = std::make_shared<Inode>();
      dir_changed();
    }
    auto f = std::make_shared<SimFile>(this, cur_[name]);
    if (truncate) f->truncate(0);
    return f;
  }
  bool exists(const std::string& name) override { check(); return cur_.count(name) > 0; }
  void remove(const std::string& name) override { check(); cur_.erase(name); dir_changed(); }
  void rename(const std::string& from, const std::string& to) override {
    check();
    cur_[to] = cur_.at(from);
    cur_.erase(from);
    dir_changed();
  }
  std::vector<std::string> list() override {
    check();
    std::vector<std::string> out;
    for (auto& [name, i] : cur_) out.push_back(name);
    return out;
  }
  void sync_dir() override {
    tick();
    durable_ = cur_;
    history_.clear();
  }

 private:
  void check() const { if (crashed_) throw SimCrash(); }
  void tick() {
    check();
    if (countdown_ >= 0 && countdown_-- == 0) {
      crashed_ = true;
      throw SimCrash();
    }
  }
  void dir_changed() {
    history_.push_back(cur_);
    tick();
  }

  std::mt19937_64 rng_;
  int countdown_ = -1;
  bool crashed_ = false;
  Dir cur_, durable_;
  std::vector<Dir> history_;
};
