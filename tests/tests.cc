#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <thread>

#include "pagedb/db.h"
#include "sim_fs.h"

using namespace pagedb;
using Map = std::map<std::string, std::string>;
using Rng = std::mt19937_64;

#define CHECK(x) \
  do { if (!(x)) { std::fprintf(stderr, "%s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #x); \
                   std::abort(); } } while (0)
template <class E, class F>
void check_throws(F f) {
  try { f(); } catch (const E&) { return; }
  CHECK(!"expected an exception");
}

struct TempDir {
  std::string path;
  TempDir() {
    std::string t = (std::filesystem::temp_directory_path() / "pagedb-XXXXXX").string();
    path = mkdtemp(t.data());
  }
  ~TempDir() { std::filesystem::remove_all(path); }
};

static std::string key(uint64_t n) {
  char b[32];
  std::snprintf(b, sizeof b, "key%08llu", static_cast<unsigned long long>(n));
  return b;
}
static std::string random_value(Rng& rng) {
  size_t n = rng() % 8 == 0 ? rng() % (kMaxValue + 1) : rng() % 100;
  return std::string(n, char('a' + rng() % 26));
}
static Map contents(DB& db) {
  Map m;
  db.run([&](Transaction& t) {
    m.clear();
    std::string last;
    t.scan("", "", [&](auto k, auto v) {
      CHECK(last < k);
      last = k;
      m.emplace(k, v);
      return true;
    });
  });
  return m;
}

// ----------------------------------------------------------------

static void basic() {
  TempDir d;
  {
    auto db = DB::open(d.path);
    auto t = db->begin();
    t->put("b", "2");
    t->put("a", "1");
    t->put("c", "");
    t->put("b", "two");
    CHECK(t->get("b") == "two" && t->get("c") == "" && !t->get("d"));
    CHECK(t->del("c") && !t->del("c"));
    t->commit();
    check_throws<Error>([&] { t->get("a"); });

    t = db->begin();
    t->put("a", "changed");
    t->del("b");
    t->put("z", "new");
    t->abort();
    CHECK((contents(*db) == Map{{"a", "1"}, {"b", "two"}}));

    { auto u = db->begin(); u->put("a", "dropped"); }  // the destructor rolls back
    t = db->begin();
    CHECK(t->get("a") == "1");
    check_throws<Error>([&] { t->put("", "x"); });
    check_throws<Error>([&] { t->put(std::string(256, 'k'), "x"); });
    check_throws<Error>([&] { t->put("k", std::string(701, 'v')); });
    t->put(std::string(255, 'k'), std::string(700, 'v'));
    t->put(std::string("\0\xff", 2), "binary");
    t->commit();
    check_throws<IoError>([&] { DB::open(d.path); });  // locked by this handle
  }
  auto db = DB::open(d.path);
  CHECK(contents(*db).size() == 4);
  auto t = db->begin();
  CHECK(t->get("b") == "two" && t->get(std::string("\0\xff", 2)) == "binary");
  std::string seen;
  t->scan("a", "k", [&](auto k, auto) { seen += k; return true; });
  CHECK(seen == "ab");  // hi is exclusive
  t->scan("a", "", [&](auto k, auto) { seen = k; return false; });
  CHECK(seen == "a");
}

// Random operations against a std::map, with heavy deletes to force merges.
static void model() {
  for (auto policy : {Eviction::kLru, Eviction::kClock}) {
    TempDir d;
    Options o;
    o.pool_pages = 64;  // much smaller than the data
    o.eviction = policy;
    o.sync = false;
    o.checkpoint_bytes = 1 << 20;
    auto db = DB::open(d.path, o);
    Rng rng(7);
    Map want;
    uint64_t evictions = 0;
    for (int round = 0; round < 300; round++) {
      Map next = want;
      auto t = db->begin();
      bool shrinking = round / 50 % 2;
      for (int i = 0; i < 200; i++) {
        auto k = key(rng() % 5000);
        if (rng() % 10 < (shrinking ? 8 : 2)) {
          CHECK(t->del(k) == (next.erase(k) > 0));
        } else {
          next[k] = random_value(rng);
          t->put(k, next[k]);
        }
        auto g = key(rng() % 5000);
        auto it = next.find(g);
        CHECK(t->get(g) == (it == next.end() ? std::nullopt : std::optional(it->second)));
      }
      auto lo = key(rng() % 5000), hi = key(rng() % 5000);
      auto it = next.lower_bound(lo);
      t->scan(lo, hi, [&](auto k, auto v) {
        CHECK(it != next.end() && it->first == k && it->second == v);
        ++it;
        return true;
      });
      CHECK(hi <= lo || it == next.lower_bound(hi));
      if (rng() % 4) { t->commit(); want = next; } else t->abort();
      if (round % 10 == 0) { db->verify(); CHECK(contents(*db) == want); }
      if (round % 100 == 99) {
        evictions += db->stats().evictions;
        db.reset();
        db = DB::open(d.path, o);
      }
    }
    CHECK(contents(*db) == want);
    CHECK(evictions > 1000);
    // Deleting everything must collapse the tree and free its pages.
    db->run([&](Transaction& t) { for (auto& [k, v] : want) CHECK(t.del(k)); });
    db->verify();
    auto s = db->stats();
    CHECK(contents(*db).empty() && s.height == 1 && s.free_pages == s.pages - 2);
  }
}

static bool blocked(std::atomic<bool>& done) {
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  return !done;
}

static void isolation() {
  TempDir d;
  Options o;
  o.sync = false;
  auto db = DB::open(d.path, o);
  db->run([](Transaction& t) { t.put("a", "1"); t.put("c", "3"); });
  auto expect_blocks = [&](auto first, auto second) {
    auto t1 = db->begin();
    first(*t1);
    std::atomic<bool> done{false};
    std::thread th([&] { db->run(second); done = true; });
    CHECK(blocked(done));
    t1->commit();
    th.join();
  };
  auto expect_free = [&](auto first, auto second) {
    auto t1 = db->begin();
    first(*t1);
    std::thread th([&] { db->run(second); });
    th.join();  // would hang if it had to wait
    t1->commit();
  };
  auto read = [](const char* k) { return [k](Transaction& t) { t.get(k); }; };
  auto write = [](const char* k) { return [k](Transaction& t) { t.put(k, "x"); }; };
  auto scan = [](Transaction& t) { t.scan("a", "d", [](auto, auto) { return true; }); };

  expect_blocks(write("a"), read("a"));    // no dirty reads
  expect_blocks(read("a"), write("a"));    // repeatable reads
  expect_blocks(read("nope"), write("nope"));  // absence is protected as well
  expect_blocks(scan, write("b"));         // no phantoms
  expect_blocks(write("b2"), scan);
  expect_free(read("a"), read("a"));
  expect_free(scan, scan);
  expect_free(scan, read("a"));
  expect_free(write("a"), write("c"));
}

static void deadlock() {
  TempDir d;
  Options o;
  o.sync = false;
  auto db = DB::open(d.path, o);
  // T1 holds a and wants b; T2 holds b and wants a. Exactly one must fail.
  auto t1 = db->begin(), t2 = db->begin();
  t1->put("a", "1");
  t2->put("b", "2");
  std::thread th([&] { t1->put("b", "1"); t1->commit(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  check_throws<Deadlock>([&] { t2->put("a", "2"); });
  CHECK(!t2->active());
  th.join();
  CHECK((contents(*db) == Map{{"a", "1"}, {"b", "1"}}));

  // Two readers that both upgrade.
  t1 = db->begin(), t2 = db->begin();
  t1->get("a");
  t2->get("a");
  std::thread up([&] { t1->put("a", "up"); t1->commit(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  check_throws<Deadlock>([&] { t2->put("a", "no"); });
  up.join();
  CHECK(contents(*db)["a"] == "up");
  CHECK(db->stats().deadlocks == 2);
}

// Money moves between accounts while others scan the total and churn the tree.
static void threads() {
  TempDir d;
  Options o;
  o.sync = false;
  o.pool_pages = 64;  // far too small, so threads evict each other's pages
  o.checkpoint_bytes = 256 << 10;  // checkpoints in the middle of everything
  auto db = DB::open(d.path, o);
  constexpr int kAccounts = 50, kThreads = 8, kRounds = 400;
  auto acct = [](uint64_t i) { return "acct" + std::to_string(100 + i); };
  db->run([&](Transaction& t) { for (int i = 0; i < kAccounts; i++) t.put(acct(i), "1000"); });
  std::vector<std::thread> ts;
  for (int n = 0; n < kThreads; n++)
    ts.emplace_back([&, n] {
      Rng rng(n);
      for (int i = 0; i < kRounds; i++) {
        uint64_t a = rng() % kAccounts, b = rng() % kAccounts, amount = rng() % 100;
        if (a != b)
          db->run([&](Transaction& t) {  // reads first, then upgrades: deadlock-prone
            auto x = std::stol(*t.get(acct(a))), y = std::stol(*t.get(acct(b)));
            t.put(acct(a), std::to_string(x - long(amount)));
            t.put(acct(b), std::to_string(y + long(amount)));
          });
        db->run([&](Transaction& t) { t.put("counter", std::to_string(
            std::stol(t.get("counter", true).value_or("0")) + 1)); });
        auto t = db->begin();
        try {
          for (int j = 0; j < 20; j++) {
            auto k = "t" + std::to_string(n) + key(rng() % 3000);
            if (rng() % 2) t->put(k, random_value(rng)); else t->del(k);
          }
          if (rng() % 3) t->commit(); else t->abort();
        } catch (const Deadlock&) {}
        if (i % 20 == 0)
          db->run([&](Transaction& s) {
            long sum = 0;
            s.scan("acct", "accu", [&](auto, auto v) { sum += std::stol(std::string(v)); return true; });
            CHECK(sum == kAccounts * 1000);
          });
      }
    });
  for (auto& t : ts) t.join();
  db->verify();
  CHECK(contents(*db)["counter"] == std::to_string(kThreads * kRounds));
  auto s = db->stats();
  std::cout << s.deadlocks << " deadlocks, " << s.checkpoints << " checkpoints, "
            << s.evictions << " evictions\n";
  CHECK(s.evictions > 1000 && s.deadlocks > 0 && s.checkpoints > 5);
}

// ---------------------------------------------------------------- crashes

// Run random transactions, cut the power at a random disk operation, recover
// (cutting the power during recovery too), and compare with the model.
static void power_loss_seed(uint64_t seed, int* crashes, int* in_recovery) {
  Rng rng(seed);
  auto fs = std::make_shared<SimFs>(seed);
  Options o;
  o.fs = fs;
  o.pool_pages = 64;
  Map committed;
  auto fail = [&](const char* why) {
    std::fprintf(stderr, "seed %llu: %s\n", static_cast<unsigned long long>(seed), why);
    std::abort();
  };

  for (int life = 0; life < 6; life++) {
    o.checkpoint_bytes = 16 << 10 << rng() % 6;
    o.eviction = rng() % 2 ? Eviction::kLru : Eviction::kClock;
    std::unique_ptr<DB> db;
    // Two interleaved transactions, on odd and even keys so they never block.
    struct Slot { std::unique_ptr<Transaction> txn; Map after; int ops = 0; } slot[2];
    std::optional<Map> maybe;  // the state if a commit cut off half way did count
    try {
      fs->crash_after(int(rng() % 400));
      db = DB::open("", o);
      uint64_t keys = 50 << rng() % 6;
      for (int step = 0; step < 3000; step++) {
        int side = int(rng() % 2);
        auto& s = slot[side];
        if (!s.txn) {
          s.txn = db->begin();
          s.after.clear();  // only this side's changes; '\x01' marks a delete
          s.ops = int(rng() % 40);
        }
        if (s.ops-- > 0) {
          auto k = key(rng() % keys * 2 + uint64_t(side));
          if (rng() % 3 == 0) { s.txn->del(k); s.after[k] = "\x01"; }
          else { auto v = random_value(rng); s.txn->put(k, v); s.after[k] = v; }
        } else if (rng() % 5 == 0) {
          s.txn->abort();
          s.txn.reset();
        } else {
          Map next = committed;
          for (auto& [k, v] : s.after)
            if (v == "\x01") next.erase(k); else next[k] = v;
          maybe = next;
          s.txn->commit();
          s.txn.reset();
          committed = std::move(next);
          maybe.reset();
        }
        if (rng() % 500 == 0) db->checkpoint();
      }
    } catch (const std::exception& e) {
      if (!fs->crashed()) fail(e.what());
    }
    for (auto& s : slot) s.txn.reset();
    db.reset();
    if (fs->crashed()) ++*crashes;

    // Reboot until recovery gets through.
    for (int attempt = 0;; attempt++) {
      fs->reboot();
      if (attempt < 4 && rng() % 2) fs->crash_after(int(rng() % 60));
      try {
        db = DB::open("", o);
        fs->crash_after(-1);
        db->verify();
        break;
      } catch (const std::exception& e) {
        if (!fs->crashed()) fail(e.what());
        db.reset();
        ++*in_recovery;
      }
    }
    Map got = contents(*db);
    if (maybe && got == *maybe) committed = *maybe;
    if (got != committed) fail("contents are wrong after recovery");
  }
}

static void power_loss(int argc, char** argv) {
  uint64_t seeds = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 400;
  uint64_t first = argc > 3 ? std::strtoull(argv[3], nullptr, 10) : 1;
  std::atomic<uint64_t> next{first};
  std::atomic<int> crashes{0}, in_recovery{0};
  std::vector<std::thread> ts;
  for (unsigned i = 0; i < std::clamp(std::thread::hardware_concurrency() / 2, 1u, 4u); i++)
    ts.emplace_back([&] {
      int c = 0, r = 0;
      for (uint64_t s; (s = next++) < first + seeds;) power_loss_seed(s, &c, &r);
      crashes += c;
      in_recovery += r;
    });
  for (auto& t : ts) t.join();
  std::cout << crashes << " crashes while running, " << in_recovery << " during recovery\n";
  CHECK(crashes > 0);
}

// The same idea with a real process, a real file system and SIGKILL.
static void kill9() {
  TempDir d;
  long acked = 0;
  for (int round = 0; round < 10; round++) {
    int fd[2];
    CHECK(pipe(fd) == 0);
    pid_t p = fork();
    if (p == 0) {
      Options o;
      o.pool_pages = 64;
      o.checkpoint_bytes = 200 << 10;
      auto db = DB::open(d.path, o);
      for (long n = acked + 1;; n++) {
        // Both keys change together, or neither does.
        db->run([&](Transaction& t) {
          t.put("n", std::to_string(n));
          t.put(key(uint64_t(n)), std::string(300, 'x'));
        });
        if (write(fd[1], &n, sizeof n) != sizeof n) _exit(1);
      }
    }
    close(fd[1]);
    std::this_thread::sleep_for(std::chrono::milliseconds(150 + round * 17));
    kill(p, SIGKILL);
    waitpid(p, nullptr, 0);
    for (long n; read(fd[0], &n, sizeof n) == sizeof n;) acked = n;
    close(fd[0]);

    auto db = DB::open(d.path);
    db->verify();
    auto m = contents(*db);
    long n = m.count("n") ? std::stol(m["n"]) : 0;
    CHECK(n == acked || n == acked + 1);  // the last one may lack only its ack
    CHECK(long(m.size()) == n + (n > 0));
    acked = n;
  }
  std::cout << acked << " transactions survived 10 kills\n";
  CHECK(acked > 0);
}

static void corruption() {
  TempDir d;
  auto fill = [](Transaction& t) { for (int i = 0; i < 500; i++) t.put(key(i), "value"); };
  { DB::open(d.path)->run(fill); }
  {
    std::fstream f(d.path + "/data", std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(2 * 4096 + 4000);
    f.put('\x7f');  // one flipped byte in a leaf
  }
  auto db = DB::open(d.path);
  check_throws<Corruption>([&] { db->verify(); });
  db.reset();
  std::filesystem::remove(d.path + "/control");
  check_throws<Corruption>([&] { DB::open(d.path); });  // never silently start afresh
}

int main(int argc, char** argv) {
  std::string t = argc > 1 ? argv[1] : "all";
  auto want = [&](const char* n) { return t == "all" || t == n; };
  bool ran = false;
#define RUN(name, call) if (want(name)) { call; std::cout << name << ": ok\n"; ran = true; }
  RUN("basic", basic());
  RUN("model", model());
  RUN("isolation", isolation());
  RUN("deadlock", deadlock());
  RUN("threads", threads());
  RUN("power_loss", power_loss(argc, argv));
  RUN("kill9", kill9());
  RUN("corruption", corruption());
  return ran ? 0 : 2;
}
