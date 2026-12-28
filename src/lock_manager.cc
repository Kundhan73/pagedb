#include "lock_manager.h"

#include <algorithm>

#include "pagedb/db.h"

namespace pagedb {
namespace {

constexpr bool kCompatible[5][5] = {
    //          IS     IX     S      SIX    X
    /* IS  */ {true, true, true, true, false},
    /* IX  */ {true, true, false, false, false},
    /* S   */ {true, false, true, false, false},
    /* SIX */ {true, false, false, false, false},
    /* X   */ {false, false, false, false, false},
};

// The weakest mode that grants everything both a and b do.
LockMode combine(LockMode a, LockMode b) {
  if (a == b) return a;
  if (a > b) std::swap(a, b);
  if (a == kIX && b == kS) return kSIX;
  return b;
}

}  // namespace

std::vector<uint64_t> LockManager::blockers(const Queue& q, const Request& r) {
  std::vector<uint64_t> out;
  LockMode want = r.upgrading ? r.want : r.mode;
  bool ahead = true;  // is o in front of r in the queue?
  for (auto& o : q.reqs) {
    if (&o == &r) {
      ahead = false;
      continue;
    }
    bool conflict = o.granted && !kCompatible[o.mode][want];
    // First come, first served, so writers are not starved by a stream of
    // readers. Upgrades jump the queue: they already hold the lock, so nobody
    // behind them could make progress anyway.
    if (!r.upgrading && (o.upgrading || (ahead && !o.granted))) conflict = true;
    if (conflict) out.push_back(o.txn);
  }
  return out;
}

// Depth-first search of the waits-for graph, which is derived from the queues
// rather than stored. Edges appear only when somebody starts to wait, so
// checking at that moment finds every deadlock.
bool LockManager::closes_cycle(uint64_t start) const {
  std::vector<uint64_t> stack{start};
  std::unordered_set<uint64_t> seen;
  while (!stack.empty()) {
    uint64_t t = stack.back();
    stack.pop_back();
    auto w = waiting_.find(t);
    if (w == waiting_.end()) continue;
    for (uint64_t b : blockers(*w->second.first, *w->second.second)) {
      if (b == start) return true;
      if (seen.insert(b).second) stack.push_back(b);
    }
  }
  return false;
}

void LockManager::lock(uint64_t txn, std::string_view resource, LockMode mode) {
  std::unique_lock lk(mu_);
  std::string key(resource);
  Queue& q = queues_[key];
  auto r = std::find_if(q.reqs.begin(), q.reqs.end(), [&](auto& x) { return x.txn == txn; });
  if (r != q.reqs.end()) {
    LockMode want = combine(r->mode, mode);
    if (want == r->mode) return;
    r->upgrading = true;
    r->want = want;
  } else {
    q.reqs.push_back({txn, mode, false});
    r = std::prev(q.reqs.end());
  }

  bool waited = false;
  while (!blockers(q, *r).empty()) {
    if (!waited) {
      waited = true;
      waiting_[txn] = {&q, &*r};
      if (closes_cycle(txn)) {
        waiting_.erase(txn);
        if (r->upgrading) r->upgrading = false;
        else q.reqs.erase(r);
        q.cv.notify_all();
        if (q.reqs.empty()) queues_.erase(key);
        deadlocks++;
        throw Deadlock("deadlock: transaction chosen as victim");
      }
    }
    q.cv.wait(lk);
  }
  if (waited) waiting_.erase(txn);
  if (r->upgrading) {
    r->upgrading = false;
    r->mode = r->want;
    q.cv.notify_all();  // requests behind the upgrade were waiting for it
  } else {
    r->granted = true;
    held_[txn].push_back(std::move(key));
    if (waited) q.cv.notify_all();  // compatible requests behind us may go too
  }
}

void LockManager::release_all(uint64_t txn) {
  std::lock_guard lk(mu_);
  auto h = held_.find(txn);
  if (h == held_.end()) return;
  for (auto& key : h->second) {
    auto q = queues_.find(key);
    q->second.reqs.remove_if([&](auto& r) { return r.txn == txn; });
    if (q->second.reqs.empty()) queues_.erase(q);  // nobody waits on it either
    else q->second.cv.notify_all();
  }
  held_.erase(h);
}

}  // namespace pagedb
