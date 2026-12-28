// B+tree of variable-length keys and values, with logging built in.
//
// Latching: every operation holds the tree latch in shared mode and then one
// leaf latch. Splits and merges retake the tree latch exclusively. Internal
// nodes therefore change only while nobody else is in the tree, and readers
// can walk them without latching each one.
#pragma once

#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "buffer_pool.h"

namespace pagedb {

// Where a change belongs in its transaction's chain of log records.
struct LogCtx {
  uint64_t txn;
  Lsn* first;         // set by the transaction's first record
  Lsn* last;          // in: its previous record; out: the new one
  bool clr = false;   // this change undoes another
  Lsn undo_next = 0;  // for a CLR: what remains to be undone
};

struct UpdateRec {
  PageId page;
  bool is_put, had_old, has_image;
  Lsn undo_next;
  std::string_view key, value, old, image;
  std::string encode() const;
  static UpdateRec decode(std::string_view body);
};

class BTree {
 public:
  BTree(BufferPool* pool, Wal* wal, const std::atomic<Lsn>* checkpoint)
      : pool_(pool), wal_(wal), checkpoint_(checkpoint) {}

  void create();  // format the meta page and an empty root

  std::optional<std::string> get(std::string_view key);
  void put(const LogCtx& ctx, std::string_view key, std::string_view value);
  bool del(const LogCtx& ctx, std::string_view key);
  // Copies the next entries with key >= lo (> lo if after). Returns false once
  // the end of the tree has been reached.
  using Entries = std::vector<std::pair<std::string, std::string>>;
  bool next_batch(std::string_view lo, bool after, size_t max, Entries* out);

  void redo(const Record& r);  // single-threaded, during recovery
  void verify();
  void shape(uint32_t* pages, uint32_t* free_pages, uint32_t* height);

  // Held exclusively by a checkpoint to stop all changes.
  std::shared_mutex& latch() { return latch_; }

 private:
  class Smo;  // structure modification: a split or merge, logged atomically
  PageRef find_leaf(std::string_view key);
  void log_update(const LogCtx& ctx, const PageRef& leaf, UpdateRec rec);
  void make_room(std::string_view key, std::string_view value);
  PageRef split_child(Smo& smo, const PageRef& parent, PageRef node, std::string_view key);
  void merge_around(std::string_view key);
  struct Walk;
  void verify_node(PageId id, int level, const std::string* lo, const std::string* hi, Walk* w);

  BufferPool* pool_;
  Wal* wal_;
  const std::atomic<Lsn>* checkpoint_;
  std::shared_mutex latch_;
};

}  // namespace pagedb
