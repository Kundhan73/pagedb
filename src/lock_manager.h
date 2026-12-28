// Transaction locks (held until commit), as opposed to latches (held for a few
// instructions). Two levels: the whole tree, and single keys.
//
//   get:  IS on the tree, S on the key      put/del: IX on the tree, X on the key
//   scan: S on the tree  -> no phantoms, because every writer needs IX
#pragma once

#include <atomic>
#include <condition_variable>
#include <list>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace pagedb {

enum LockMode : int { kIS, kIX, kS, kSIX, kX };

class LockManager {
 public:
  // Blocks until granted. Throws Deadlock if waiting would close a cycle.
  void lock(uint64_t txn, std::string_view resource, LockMode mode);
  void release_all(uint64_t txn);

  std::atomic<uint64_t> deadlocks{0};

 private:
  struct Request {
    uint64_t txn;
    LockMode mode;     // held mode, or the wanted one while not yet granted
    bool granted;
    bool upgrading = false;
    LockMode want{};   // when upgrading
  };
  struct Queue {
    std::list<Request> reqs;
    std::condition_variable cv;
  };

  // The transactions that `r` has to wait for.
  static std::vector<uint64_t> blockers(const Queue& q, const Request& r);
  bool closes_cycle(uint64_t start) const;

  std::mutex mu_;
  std::unordered_map<std::string, Queue> queues_;  // node-based: Queue& is stable
  std::unordered_map<uint64_t, std::vector<std::string>> held_;
  std::unordered_map<uint64_t, std::pair<Queue*, Request*>> waiting_;
};

}  // namespace pagedb
