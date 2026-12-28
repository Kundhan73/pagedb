// Interactive shell: pagedb DIR
#include <unistd.h>

#include <iostream>
#include <sstream>

#include "pagedb/db.h"

using namespace pagedb;

static const char* kHelp =
    "  put KEY VALUE   get KEY   del KEY   scan [FROM [TO]]\n"
    "  begin   commit   abort      (without begin, each command is its own transaction)\n"
    "  checkpoint   stats   verify\n"
    "  crash           exit at once, without cleaning up\n"
    "  quit\n";

int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "usage: pagedb DIR\n";
    return 2;
  }
  try {
    auto db = DB::open(argv[1]);
    auto s = db->stats();
    if (s.recovered_records || s.recovered_undone_txns)
      std::cout << "recovered: replayed " << s.recovered_records << " log records, rolled back "
                << s.recovered_undone_txns << " unfinished transaction(s)\n";
    std::unique_ptr<Transaction> txn;
    std::string line;
    bool tty = isatty(0);
    while ((!tty || std::cout << (txn ? "pagedb*> " : "pagedb> ") << std::flush) &&
           std::getline(std::cin, line)) {
      std::istringstream in(line);
      std::string cmd, a, b;
      in >> cmd >> a;
      std::getline(in >> std::ws, b);
      if (cmd.empty()) continue;
      try {
        bool own = !txn;
        auto with = [&](auto fn) {
          if (own) txn = db->begin();
          try {
            fn(*txn);
            if (own) txn->commit();
          } catch (...) {
            if (own) txn.reset();
            throw;
          }
          if (own) txn.reset();
        };
        if (cmd == "put") {
          with([&](Transaction& t) { t.put(a, b); });
          std::cout << "ok\n";
        } else if (cmd == "get") {
          with([&](Transaction& t) { std::cout << t.get(a).value_or("(not found)") << "\n"; });
        } else if (cmd == "del") {
          with([&](Transaction& t) { std::cout << (t.del(a) ? "ok\n" : "(not found)\n"); });
        } else if (cmd == "scan") {
          size_t n = 0;
          with([&](Transaction& t) {
            t.scan(a, b, [&](auto k, auto v) {
              std::cout << k << " = " << v << "\n";
              return ++n < 1000;
            });
          });
          std::cout << "(" << n << " rows)\n";
        } else if (cmd == "begin") {
          if (txn) throw Error("already in a transaction");
          txn = db->begin();
        } else if (cmd == "commit" || cmd == "abort") {
          if (!txn) throw Error("no transaction");
          auto t = std::move(txn);
          if (cmd == "commit") t->commit(); else t->abort();
          std::cout << "ok\n";
        } else if (cmd == "checkpoint") {
          db->checkpoint();
          std::cout << "ok\n";
        } else if (cmd == "verify") {
          db->verify();
          std::cout << "tree is consistent\n";
        } else if (cmd == "stats") {
          s = db->stats();
          std::cout << "pages " << s.pages << " (" << s.free_pages << " free), height " << s.height
                    << "\npool  " << s.pool_hits << " hits, " << s.pool_misses << " misses, "
                    << s.evictions << " evictions\nlog   " << s.wal_bytes << " bytes, "
                    << s.wal_syncs << " syncs, " << s.checkpoints << " checkpoints\n";
        } else if (cmd == "crash") {
          std::cout << std::flush;
          _exit(1);
        } else if (cmd == "quit" || cmd == "exit") {
          break;
        } else {
          std::cout << kHelp;
        }
      } catch (const Error& e) {
        std::cout << "error: " << e.what() << "\n";
      }
    }
  } catch (const Error& e) {
    std::cerr << "pagedb: " << e.what() << "\n";
    return 1;
  }
}
