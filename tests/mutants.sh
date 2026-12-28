#!/bin/bash
# Do the tests catch real bugs? Break one safety rule at a time in a copy of the
# source and expect the named test to fail. Usage: tests/mutants.sh
cd "$(dirname "$0")/.." || exit 1
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mutant() { # name, test, file, perl substitution
  local d="$tmp/$1"; mkdir -p "$d"; cp -R include src tests bench CMakeLists.txt "$d"
  sed -i.bak 's/ -Werror//' "$d/CMakeLists.txt"  # removing code leaves unused variables
  perl -0pi -e "$4" "$d/src/$3"
  if cmp -s "src/$3" "$d/src/$3"; then echo "BROKEN    $1: the pattern no longer matches"; return 1; fi
  if ! { cmake -S "$d" -B "$d/b" && cmake --build "$d/b" --target pagedb_test; } >"$d/log" 2>&1
  then echo "BROKEN    $1: does not compile"; grep error "$d/log" | head -3; return 1; fi
  "$d/b/pagedb_test" $2 >"$d/out" 2>&1 & local pid=$!
  ( sleep 40; kill -9 $pid ) >/dev/null 2>&1 & local dog=$!
  if wait $pid 2>/dev/null; then echo "SURVIVED  $1"; kill $dog; return 1; fi
  kill $dog 2>/dev/null; echo "caught    $1: $(grep -m1 -oE 'seed.*|CHECK.*' "$d/out" || echo 'hung')"
}
pids=()
go() { while [ "$(jobs -rp | wc -l)" -ge 4 ]; do sleep 0.2; done; mutant "$@" & pids+=($!); }
go page-before-log        power_loss buffer_pool.cc 's/wal_->flush\(p.h\(\).lsn\);//'
go no-full-page-images    power_loss btree.cc 's/leaf.page\(\).h\(\).lsn <= checkpoint_->load\(std::memory_order_acquire\)/checkpoint_ == nullptr/'
go commit-without-flush   power_loss db.cc 's/if \(lsn\) wal.flush\(lsn\);//'
go checkpoint-no-fsync    power_loss db.cc 's/      file->sync\(\);\n//'
go rename-no-dir-sync     power_loss db.cc 's/    fs->sync_dir\(\);\n//'
go keep-torn-tail         "power_loss 100 1900" wal.cc 's/  segs_.back\(\).file->truncate\(end - segs_.back\(\).start\);\n//'
go drop-log-too-early     power_loss db.cc 's/wal.drop_before\(std::min\(lsn, oldest\)\)/wal.drop_before(lsn)/'
go no-undo                power_loss db.cc 's/      rollback\(\*active\[id\]\);//'
go scan-without-lock      threads    db.cc 's/lock\(kTreeLock, kS\);//'
go no-deadlock-check      deadlock   lock_manager.cc 's/if \(closes_cycle\(txn\)\)/if (false)/'
rc=0; for p in "${pids[@]}"; do wait "$p" || rc=1; done; exit $rc
