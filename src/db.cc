// Transactions, checkpoints and crash recovery.
#include "pagedb/db.h"

#include <map>

#include "btree.h"
#include "lock_manager.h"

namespace pagedb {

struct Transaction::State {
  uint64_t id;
  Lsn first = 0;  // the oldest log record a rollback would need
  Lsn last = 0;   // newest record; 0 while the transaction is read-only
};

namespace {
constexpr std::string_view kTreeLock = "";  // keys are never empty

struct Control {  // the file that says where recovery starts
  char magic[8];
  Lsn checkpoint;
  uint32_t crc;
  uint32_t pad;
};
constexpr char kMagic[8] = {'p', 'a', 'g', 'e', 'd', 'b', '0', '1'};

struct ActiveTxn { uint64_t id; Lsn first, last; };  // body of a checkpoint record
}  // namespace

struct DB::Impl {
  using State = Transaction::State;

  Options opt;
  std::shared_ptr<Fs> fs;
  std::shared_ptr<File> file;
  Wal wal;
  BufferPool pool;
  LockManager locks;
  std::atomic<Lsn> checkpoint_lsn{0};
  BTree tree;

  std::mutex txn_mu;  // guards `active`, and makes ending a txn atomic with logging it
  std::map<uint64_t, std::shared_ptr<State>> active;
  uint64_t next_txn = 1;

  std::mutex checkpoint_mu;
  std::atomic<uint64_t> bytes_at_checkpoint{0}, checkpoints{0};
  uint64_t recovered_records = 0, recovered_undone = 0;

  Impl(Options o, std::shared_ptr<Fs> f)
      : opt(std::move(o)),
        fs(std::move(f)),
        file(fs->open("data", false)),
        wal(fs.get(), opt.sync),
        pool(file.get(), &wal, opt.pool_pages, opt.eviction),
        tree(&pool, &wal, &checkpoint_lsn) {}

  void open() {
    if (fs->exists("control")) {
      recover();
      return;
    }
    // The control file is written last, so without one the database was never
    // finished. Do not "create" over something that clearly holds data.
    if (file->size() > 2 * kPageSize) throw Corruption("control file is missing");
    wal.create();
    tree.create();
    checkpoint();
  }

  // -------------------------------------------------------- checkpoint

  void write_control(Lsn lsn) {
    Control c{};
    std::memcpy(c.magic, kMagic, sizeof c.magic);
    c.checkpoint = lsn;
    c.crc = crc32c(&c, offsetof(Control, crc));
    auto f = fs->open("control.tmp", true);
    f->write(0, &c, sizeof c);
    f->sync();
    fs->rename("control.tmp", "control");  // atomic: old or new, never a mix
    fs->sync_dir();
  }

  // Writes every dirty page, so that recovery can start from here and older
  // log can be deleted. Transactions may be in progress, but no change to the
  // tree can happen meanwhile.
  void checkpoint() {
    std::lock_guard one(checkpoint_mu);
    checkpoint_locked();
  }
  void checkpoint_locked() {
    try {
      do_checkpoint();
    } catch (...) {
      // After a failed fsync the kernel may mark the pages clean although they
      // never reached the disk. Retrying would "succeed" and lose data.
      wal.poison();
      throw;
    }
  }
  void do_checkpoint() {
    wal.check();
    Lsn lsn, oldest;
    {
      std::unique_lock tree_latch(tree.latch());
      pool.flush_all();
      file->sync();
      wal.roll();
      std::lock_guard lk(txn_mu);
      std::string body;
      oldest = ~Lsn(0);
      for (auto& [id, s] : active) {
        if (!s->last) continue;
        ActiveTxn a{id, s->first, s->last};
        body.append(reinterpret_cast<char*>(&a), sizeof a);
        oldest = std::min(oldest, s->first);
      }
      lsn = wal.append(RecType::kCheckpoint, 0, 0, body);
      // From here on, the first change to any page logs its full image.
      checkpoint_lsn.store(lsn, std::memory_order_release);
      bytes_at_checkpoint = wal.bytes.load();
    }
    wal.flush(lsn);
    write_control(lsn);
    wal.drop_before(std::min(lsn, oldest));
    checkpoints++;
  }
  void maybe_checkpoint() {
    if (wal.bytes - bytes_at_checkpoint < opt.checkpoint_bytes) return;
    std::unique_lock one(checkpoint_mu, std::try_to_lock);
    if (one && wal.bytes - bytes_at_checkpoint >= opt.checkpoint_bytes) checkpoint_locked();
  }

  // -------------------------------------------------------- recovery

  // ARIES in outline. Redo: repeat history from the last checkpoint, including
  // the changes of transactions that never finished. Undo: roll those back.
  // Analysis happens during redo; a checkpoint leaves no dirty pages, so there
  // is no dirty page table to rebuild first.
  void recover() {
    Control c{};
    if (fs->open("control", false)->read(0, &c, sizeof c) != sizeof c ||
        std::memcmp(c.magic, kMagic, sizeof kMagic) != 0 ||
        c.crc != crc32c(&c, offsetof(Control, crc)))
      throw Corruption("bad control file");
    wal.open_existing();
    checkpoint_lsn = c.checkpoint;

    std::map<uint64_t, State> losers;
    Lsn lsn = c.checkpoint;
    auto r = wal.read(lsn);
    if (!r || r->h.type != RecType::kCheckpoint) throw Corruption("checkpoint record is missing");
    for (size_t i = 0; i + sizeof(ActiveTxn) <= r->body.size(); i += sizeof(ActiveTxn)) {
      ActiveTxn a;
      std::memcpy(&a, r->body.data() + i, sizeof a);
      losers[a.id] = {a.id, a.first, a.last};
    }
    for (lsn = r->end(); (r = wal.read(lsn)); lsn = r->end()) {
      switch (r->h.type) {
        case RecType::kUpdate:
        case RecType::kClr: {
          auto& s = losers[r->h.txn];
          s.id = r->h.txn;
          if (!s.first) s.first = lsn;
          s.last = lsn;
          tree.redo(*r);
          break;
        }
        case RecType::kImages: tree.redo(*r); break;
        case RecType::kCommit:
        case RecType::kEnd: losers.erase(r->h.txn); break;
        case RecType::kCheckpoint: break;  // its control file was never written
      }
      recovered_records++;
    }
    wal.finish_recovery(lsn);  // the first invalid record is the end of the log

    // Order does not matter: with strict two-phase locking, no two unfinished
    // transactions can have changed the same key.
    for (auto& [id, s] : losers) {
      {
        // Listed as active, so that a crash during recovery loses nothing.
        std::lock_guard lk(txn_mu);
        active[id] = std::make_shared<State>(s);
      }
      rollback(*active[id]);
      recovered_undone++;
      next_txn = std::max(next_txn, id + 1);
    }
    checkpoint();
  }

  // -------------------------------------------------------- transactions

  // Undo is logical: it goes through the tree by key, because a split may have
  // moved the key to another page since. Every step logs a CLR that points at
  // the next record to undo, so a crash during rollback resumes, not repeats.
  void rollback(State& s) {
    if (s.last) {
      for (Lsn lsn = s.last; lsn;) {
        auto r = wal.read(lsn);
        if (!r) throw Corruption("undo: log record is missing");
        UpdateRec u = UpdateRec::decode(r->body);
        if (r->h.type == RecType::kClr) {
          lsn = u.undo_next;
          continue;
        }
        LogCtx ctx{s.id, &s.first, &s.last, true, r->h.prev};
        if (u.had_old) tree.put(ctx, u.key, u.old);
        else tree.del(ctx, u.key);
        lsn = r->h.prev;
      }
    }
    std::lock_guard lk(txn_mu);
    if (s.last) wal.append(RecType::kEnd, s.id, s.last, {});
    active.erase(s.id);
  }

  void commit(State& s) {
    Lsn lsn = 0;
    {
      std::lock_guard lk(txn_mu);
      if (s.last) lsn = wal.append(RecType::kCommit, s.id, s.last, {});
      active.erase(s.id);
    }
    // Locks are kept until the commit is durable, so nobody can read a value
    // that a crash might still take back.
    if (lsn) wal.flush(lsn);
  }

  void write(State& s, const std::function<void(const LogCtx&)>& change) {
    wal.check();
    change(LogCtx{s.id, &s.first, &s.last});
  }
};

// ---------------------------------------------------------------- DB

DB::DB(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

std::unique_ptr<DB> DB::open(const std::string& dir, Options options) {
  auto fs = options.fs ? options.fs : make_posix_fs(dir);
  auto impl = std::make_unique<Impl>(std::move(options), std::move(fs));
  impl->open();
  return std::unique_ptr<DB>(new DB(std::move(impl)));
}

DB::~DB() {
  try {
    impl_->checkpoint();
  } catch (...) {
    // Nothing is lost: the next open recovers from the log.
  }
}

std::unique_ptr<Transaction> DB::begin() {
  impl_->wal.check();
  std::lock_guard lk(impl_->txn_mu);
  auto s = std::make_shared<Transaction::State>();
  s->id = impl_->next_txn++;
  impl_->active[s->id] = s;
  return std::unique_ptr<Transaction>(new Transaction(this, std::move(s)));
}

void DB::run(const std::function<void(Transaction&)>& fn) {
  for (;;) {
    auto t = begin();
    try {
      fn(*t);
      if (t->active()) t->commit();
      return;
    } catch (const Deadlock&) {
      // Its locks are gone, so the other transaction can finish. Try again.
    }
  }
}

void DB::checkpoint() { impl_->checkpoint(); }
void DB::verify() { impl_->tree.verify(); }

Stats DB::stats() {
  auto& i = *impl_;
  Stats s{};
  s.pool_hits = i.pool.hits;
  s.pool_misses = i.pool.misses;
  s.evictions = i.pool.evictions;
  s.page_writes = i.pool.writes;
  s.wal_bytes = i.wal.bytes;
  s.wal_syncs = i.wal.syncs;
  s.checkpoints = i.checkpoints;
  s.deadlocks = i.locks.deadlocks;
  s.recovered_records = i.recovered_records;
  s.recovered_undone_txns = i.recovered_undone;
  i.tree.shape(&s.pages, &s.free_pages, &s.height);
  return s;
}

// ---------------------------------------------------------------- Transaction

namespace {
void check_key(std::string_view key) {
  if (key.empty() || key.size() > kMaxKey) throw Error("key must be 1 to 255 bytes");
}
}  // namespace

Transaction::~Transaction() {
  if (!state_) return;
  try {
    abort();
  } catch (...) {
    // The log failed. Recovery will roll this transaction back.
  }
}

void Transaction::lock(std::string_view resource, int mode) {
  if (!state_) throw Error("transaction has already ended");
  try {
    db_->impl_->locks.lock(state_->id, resource, LockMode(mode));
  } catch (const Deadlock&) {
    abort();
    throw;
  }
}

std::optional<std::string> Transaction::get(std::string_view key, bool for_update) {
  check_key(key);
  lock(kTreeLock, for_update ? kIX : kIS);
  lock(key, for_update ? kX : kS);
  db_->impl_->wal.check();
  return db_->impl_->tree.get(key);
}

void Transaction::put(std::string_view key, std::string_view value) {
  check_key(key);
  if (value.size() > kMaxValue) throw Error("value is longer than 700 bytes");
  lock(kTreeLock, kIX);
  lock(key, kX);
  db_->impl_->write(*state_, [&](const LogCtx& c) { db_->impl_->tree.put(c, key, value); });
}

bool Transaction::del(std::string_view key) {
  check_key(key);
  lock(kTreeLock, kIX);
  lock(key, kX);
  bool found = false;
  db_->impl_->write(*state_, [&](const LogCtx& c) { found = db_->impl_->tree.del(c, key); });
  return found;
}

void Transaction::scan(std::string_view lo, std::string_view hi, const Visitor& visit) {
  lock(kTreeLock, kS);
  std::string from(lo);
  bool after = false, more = true;
  BTree::Entries batch;
  while (more) {
    db_->impl_->wal.check();
    batch.clear();
    more = db_->impl_->tree.next_batch(from, after, 256, &batch);
    // No latch is held here, so the visitor may use the transaction.
    for (auto& [k, v] : batch) {
      if (!hi.empty() && k >= hi) return;
      if (!visit(k, v)) return;
      if (!state_) throw Error("transaction ended during its own scan");
    }
    if (!batch.empty()) from = batch.back().first;
    after = true;
  }
}

void Transaction::commit() {
  if (!state_) throw Error("transaction has already ended");
  auto s = std::move(state_);
  auto& impl = *db_->impl_;
  try {
    impl.commit(*s);
  } catch (...) {
    impl.locks.release_all(s->id);
    throw;
  }
  impl.locks.release_all(s->id);
  try {
    impl.maybe_checkpoint();
  } catch (...) {
    // This transaction is durable all the same; the next call will report it.
  }
}

void Transaction::abort() {
  if (!state_) throw Error("transaction has already ended");
  auto s = std::move(state_);
  auto& impl = *db_->impl_;
  try {
    impl.rollback(*s);
  } catch (...) {
    impl.wal.poison();
    impl.locks.release_all(s->id);
    throw;
  }
  impl.locks.release_all(s->id);
}

}  // namespace pagedb
