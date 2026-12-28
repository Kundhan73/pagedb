// Prints Markdown tables. Takes about a minute; run it on an idle machine.
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <random>
#include <thread>
#include <vector>

#include "pagedb/db.h"
#ifdef HAVE_SQLITE
#include <sqlite3.h>
#endif

using namespace pagedb;
using Clock = std::chrono::steady_clock;
using Rng = std::mt19937_64;

constexpr int kRows = 500'000, kBatch = 1000, kOps = 300'000;
constexpr size_t kCachePages = 64 << 10;  // 256 MiB: everything fits
static const std::string kValue(100, 'v');

static double since(Clock::time_point t) {
  return std::chrono::duration<double>(Clock::now() - t).count();
}
static std::string key(uint64_t n) {
  char b[17];
  std::snprintf(b, sizeof b, "user%012llu", static_cast<unsigned long long>(n));
  return b;
}
// Always a new value: SQLite skips an update that would not change anything.
static std::string value(uint64_t n) { return key(n) + std::string(84, 'v'); }
static std::string dir(const char* name) {
  auto p = std::filesystem::temp_directory_path() / "pagedb-bench" / name;
  std::filesystem::remove_all(p);
  std::filesystem::create_directories(p.parent_path());
  return p.string();
}
#define REQUIRE(x) do { if (!(x)) { std::fprintf(stderr, "failed: %s\n", #x); std::exit(1); } } while (0)

struct Result { double load, get, update, scan; };

template <class Body>  // runs body(i) for each i, in transactions of kBatch
static double batched(DB& db, int n, Body body) {
  auto t0 = Clock::now();
  for (int i = 0; i < n; i += kBatch) {
    auto t = db.begin();
    for (int j = i; j < i + kBatch; j++) body(*t, j);
    t->commit();
  }
  return n / since(t0);
}

static Result run_pagedb() {
  Options o;
  o.pool_pages = kCachePages;
  auto db = DB::open(dir("a"), o);
  Rng rng(1);
  Result r{};
  r.load = batched(*db, kRows, [&](Transaction& t, int i) { t.put(key(uint64_t(i)), kValue); });
  r.get = batched(*db, kOps, [&](Transaction& t, int) { REQUIRE(t.get(key(rng() % kRows))); });
  r.update = batched(*db, kOps, [&](Transaction& t, int i) {
    t.put(key(rng() % kRows), value(uint64_t(i)));
  });
  auto t0 = Clock::now();
  int n = 0;
  db->run([&](Transaction& t) { t.scan("", "", [&](auto, auto) { return ++n, true; }); });
  REQUIRE(n == kRows);
  r.scan = n / since(t0);
  return r;
}

#ifdef HAVE_SQLITE
static Result run_sqlite() {
  sqlite3* db;
  std::string d = dir("sqlite");
  std::filesystem::create_directories(d);
  REQUIRE(sqlite3_open((d + "/db").c_str(), &db) == SQLITE_OK);
  auto exec = [&](const char* s) { REQUIRE(sqlite3_exec(db, s, 0, 0, 0) == SQLITE_OK); };
  exec("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;"
       "PRAGMA fullfsync=1; PRAGMA cache_size=-262144;"
       "CREATE TABLE kv(k BLOB PRIMARY KEY, v BLOB) WITHOUT ROWID");
  sqlite3_stmt *put, *get, *scan;
  sqlite3_prepare_v2(db, "INSERT OR REPLACE INTO kv VALUES(?,?)", -1, &put, 0);
  sqlite3_prepare_v2(db, "SELECT v FROM kv WHERE k=?", -1, &get, 0);
  sqlite3_prepare_v2(db, "SELECT k,v FROM kv ORDER BY k", -1, &scan, 0);
  auto do_put = [&](const std::string& k, const std::string& v) {
    sqlite3_bind_blob(put, 1, k.data(), int(k.size()), SQLITE_TRANSIENT);
    sqlite3_bind_blob(put, 2, v.data(), int(v.size()), SQLITE_TRANSIENT);
    REQUIRE(sqlite3_step(put) == SQLITE_DONE);
    sqlite3_reset(put);
  };
  auto do_get = [&](const std::string& k) {
    sqlite3_bind_blob(get, 1, k.data(), int(k.size()), SQLITE_TRANSIENT);
    REQUIRE(sqlite3_step(get) == SQLITE_ROW && sqlite3_column_bytes(get, 0) == 100);
    std::string copy(static_cast<const char*>(sqlite3_column_blob(get, 0)), 100);
    REQUIRE(copy[99] == 'v');
    sqlite3_reset(get);
  };
  auto batch = [&](int n, auto body) {
    auto t0 = Clock::now();
    for (int i = 0; i < n; i += kBatch) {
      exec("BEGIN");
      for (int j = i; j < i + kBatch; j++) body(j);
      exec("COMMIT");
    }
    return n / since(t0);
  };
  Rng rng(1);
  Result r{};
  r.load = batch(kRows, [&](int i) { do_put(key(uint64_t(i)), kValue); });
  r.get = batch(kOps, [&](int) { do_get(key(rng() % kRows)); });
  r.update = batch(kOps, [&](int i) { do_put(key(rng() % kRows), value(uint64_t(i))); });
  auto t0 = Clock::now();
  int n = 0;
  while (sqlite3_step(scan) == SQLITE_ROW)
    n += sqlite3_column_blob(scan, 0) && sqlite3_column_bytes(scan, 1) == 100;
  REQUIRE(n == kRows);
  r.scan = n / since(t0);
  sqlite3_finalize(put); sqlite3_finalize(get); sqlite3_finalize(scan);
  sqlite3_close(db);
  return r;
}
#endif

static void throughput() {
  Result a = run_pagedb(), b{};
  const char* other = "SQLite";
#ifdef HAVE_SQLITE
  b = run_sqlite();
  std::string name = std::string("SQLite ") + sqlite3_libversion();
  other = name.c_str();
#endif
  std::printf("### Throughput, one thread\n\n%d rows, 16-byte keys, 100-byte values, 1,000 operations "
              "per transaction, 256 MiB cache, full fsync at commit.\n\n"
              "| Operation | pagedb (ops/s) | %s (ops/s) |\n|---|---|---|\n", kRows, other);
  auto row = [](const char* n, double x, double y) {
    std::printf("| %s | %.0fk | %.0fk |\n", n, x / 1e3, y / 1e3);
  };
  row("sequential insert", a.load, b.load);
  row("random read", a.get, b.get);
  row("random update", a.update, b.update);
  row("full scan (rows/s)", a.scan, b.scan);
  std::fflush(stdout);
}

static void group_commit() {
  std::printf("\n### Group commit\n\nEach transaction writes one row and waits for its fsync.\n\n"
              "| Threads | commits/s | commits per fsync |\n|---|---|---|\n");
  auto db = DB::open(dir("b"));
  for (int threads : {1, 4, 16, 64}) {
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> commits{0};
    auto before = db->stats().wal_syncs;
    auto t0 = Clock::now();
    std::vector<std::thread> ts;
    for (int n = 0; n < threads; n++)
      ts.emplace_back([&, n] {
        for (uint64_t i = 0; !stop; i++) {
          db->run([&](Transaction& t) { t.put(key(uint64_t(n) << 32 | i), kValue); });
          commits++;
        }
      });
    std::this_thread::sleep_for(std::chrono::seconds(3));
    stop = true;
    for (auto& t : ts) t.join();
    double secs = since(t0);
    std::printf("| %d | %.0f | %.1f |\n", threads, double(commits) / secs,
                double(commits) / double(db->stats().wal_syncs - before));
    std::fflush(stdout);
  }
}

// Zipf-distributed ranks (Gray et al., as used by YCSB), scattered over the keys.
class Zipf {
 public:
  explicit Zipf(uint64_t n, double theta = 0.99) : n_(n), theta_(theta) {
    for (uint64_t i = 1; i <= n; i++) zeta_ += 1 / std::pow(double(i), theta);
    alpha_ = 1 / (1 - theta);
    eta_ = (1 - std::pow(2.0 / double(n), 1 - theta)) / (1 - (1 + std::pow(0.5, theta)) / zeta_);
  }
  uint64_t operator()(Rng& rng) {
    double u = double(rng() >> 11) * 0x1p-53, uz = u * zeta_;
    uint64_t rank = uz < 1 ? 0 : uz < 1 + std::pow(0.5, theta_) ? 1
                  : uint64_t(double(n_) * std::pow(eta_ * u - eta_ + 1, alpha_));
    return rank * 0x9E3779B97F4A7C15ull % n_;
  }
 private:
  uint64_t n_;
  double theta_, zeta_ = 0, alpha_, eta_;
};

static void eviction() {
  auto d = dir("c");
  {
    Options o;
    o.pool_pages = kCachePages;
    o.sync = false;
    auto db = DB::open(d, o);
    batched(*db, kRows, [&](Transaction& t, int i) { t.put(key(uint64_t(i)), kValue); });
  }
  std::printf("\n### Eviction policy\n\nRandom reads with the pool at 10%% of the data.\n\n"
              "| Access pattern | LRU: disk reads per lookup | CLOCK |\n|---|---|---|\n");
  Zipf zipf(kRows);
  for (int pattern = 0; pattern < 3; pattern++) {
    double rate[2];
    for (int p = 0; p < 2; p++) {
      Options o;
      o.eviction = p ? Eviction::kClock : Eviction::kLru;
      auto pages = std::filesystem::file_size(d + "/data") / 4096;
      o.pool_pages = pages / 10;
      auto db = DB::open(d, o);
      Rng rng(3);
      Stats s{};
      for (int i = 0; i < 400'000; i += 1000) {
        if (i == 100'000) s = db->stats();  // after warming up
        auto t = db->begin();
        for (int j = 0; j < 1000; j++) t->get(key(pattern ? zipf(rng) : rng() % kRows));
        if (pattern == 2 && i % 10'000 == 0) {  // now and then a scan of 5% of the rows
          int n = 0;
          t->scan(key(rng() % kRows), "", [&](auto, auto) { return ++n < kRows / 20; });
        }
        t->commit();
      }
      auto e = db->stats();
      // Not the hit rate: the upper levels of the tree nearly always hit, which
      // would make any policy look good.
      rate[p] = double(e.pool_misses - s.pool_misses) / 300'000;
    }
    const char* names[] = {"uniform", "Zipf 0.99", "Zipf 0.99 with range scans"};
    std::printf("| %s | %.3f | %.3f |\n", names[pattern], rate[0], rate[1]);
    std::fflush(stdout);
  }
}

static void recovery() {
  std::printf("\n### Crash recovery\n\nRandom updates, then the process dies without a checkpoint, "
              "leaving one transaction open.\n\n"
              "| Log to replay | records | time to open |\n|---|---|---|\n");
  for (uint64_t mb : {16, 64, 256}) {
    auto d = dir("d");
    Options o;
    o.pool_pages = kCachePages;
    o.checkpoint_bytes = ~0ull;
    pid_t p = fork();
    if (p == 0) {
      auto db = DB::open(d, o);
      Rng rng(5);
      while (db->stats().wal_bytes < mb << 20) {
        auto t = db->begin();
        for (int j = 0; j < 1000; j++) t->put(key(rng() % kRows), value(rng()));
        t->commit();
      }
      auto open = db->begin();
      for (int j = 0; j < 1000; j++) open->put(key(rng() % kRows), "lost");
      db->run([](Transaction& t) { t.put("z", "end"); });  // pushes the log out to disk
      _exit(0);
    }
    waitpid(p, nullptr, 0);
    auto t0 = Clock::now();
    auto db = DB::open(d, o);
    double secs = since(t0);
    auto s = db->stats();
    REQUIRE(s.recovered_undone_txns == 1);
    std::printf("| %llu MiB | %llu | %.2f s |\n", static_cast<unsigned long long>(mb),
                static_cast<unsigned long long>(s.recovered_records), secs);
    std::fflush(stdout);
  }
}

int main() {
  throughput();
  group_commit();
  eviction();
  recovery();
  std::filesystem::remove_all(std::filesystem::temp_directory_path() / "pagedb-bench");
}
