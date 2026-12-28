#include "btree.h"

#include <algorithm>

namespace pagedb {
namespace {

constexpr size_t kMaxSeparatorCell = 4 + kMaxKey + sizeof(PageId) + 2;
constexpr size_t kUnderfull = Page::kPayload / 4;

// Shortest string s with left < s <= right. Short separators mean more
// children per internal node and a shallower tree.
std::string separator(std::string_view left, std::string_view right) {
  size_t i = 0;
  while (i < left.size() && left[i] == right[i]) i++;
  return std::string(right.substr(0, i + 1));
}

void put_bytes(std::string* out, std::string_view s) {
  auto n = uint16_t(s.size());
  out->append(reinterpret_cast<char*>(&n), 2);
  out->append(s);
}

class Reader {
 public:
  explicit Reader(std::string_view s) : s_(s) {}
  template <class T>
  T fixed() {
    T v;
    std::memcpy(&v, take(sizeof v).data(), sizeof v);
    return v;
  }
  std::string_view bytes() { return take(fixed<uint16_t>()); }
  std::string_view take(size_t n) {
    if (n > s_.size()) throw Corruption("malformed log record");
    auto r = s_.substr(0, n);
    s_.remove_prefix(n);
    return r;
  }
  std::string_view rest() const { return s_; }

 private:
  std::string_view s_;
};

// Overwrite a page from an image written by Page::append_image.
void restore_image(const Page& p, Reader* r) {
  auto lower = r->fixed<uint16_t>();
  auto upper = r->fixed<uint16_t>();
  if (lower > upper || upper > kPageSize) throw Corruption("malformed page image");
  auto head = r->take(lower), tail = r->take(kPageSize - upper);
  std::memset(p.data(), 0, kPageSize);
  std::memcpy(p.data(), head.data(), head.size());
  std::memcpy(p.data() + upper, tail.data(), tail.size());
}

}  // namespace

std::string UpdateRec::encode() const {
  std::string b;
  b.reserve(32 + key.size() + value.size() + old.size() + image.size());
  b.append(reinterpret_cast<const char*>(&page), 4);
  b.push_back(char(is_put | had_old << 1 | has_image << 2));
  b.append(reinterpret_cast<const char*>(&undo_next), 8);
  put_bytes(&b, key);
  put_bytes(&b, value);
  put_bytes(&b, old);
  b.append(image);
  return b;
}

UpdateRec UpdateRec::decode(std::string_view body) {
  Reader r(body);
  UpdateRec u{};
  u.page = r.fixed<PageId>();
  auto flags = r.fixed<uint8_t>();
  u.is_put = flags & 1;
  u.had_old = flags & 2;
  u.has_image = flags & 4;
  u.undo_next = r.fixed<Lsn>();
  u.key = r.bytes();
  u.value = r.bytes();
  u.old = r.bytes();
  u.image = r.rest();
  return u;
}

// ---------------------------------------------------------------- SMO

// Collects the pages changed by one split or merge and logs all of them as
// images in a single record. The record is in the log entirely or not at all,
// so recovery never sees a half-finished split. It belongs to no transaction:
// if the inserting transaction rolls back, the split stays, harmlessly.
class BTree::Smo {
 public:
  explicit Smo(BTree* t) : t_(t) {}
  ~Smo() {
    // An I/O error part way through leaves unlogged changes in memory.
    if (!pages_.empty() && !committed_) t_->wal_->poison();
  }

  void touch(const PageRef& p) {
    for (auto& q : pages_)
      if (q.id() == p.id()) return;
    pages_.push_back(t_->pool_->fetch(p.id()));
  }

  PageRef alloc(PageType type, uint8_t level) {
    PageRef meta = t_->pool_->fetch(kMetaPage);
    auto& m = meta.page().meta();
    PageRef p;
    if (m.free_head != kNoPage) {
      p = t_->pool_->fetch(m.free_head);
      touch(meta);
      touch(p);
      m.free_head = p.page().h().next;
      p.page().init(p.id(), type, level);
    } else {
      PageId id = m.page_count;
      p = t_->pool_->create(id);
      touch(meta);
      m.page_count++;
      p.page().init(id, type, level);
      touch(p);
    }
    return p;
  }

  void free(const PageRef& p) {
    PageRef meta = t_->pool_->fetch(kMetaPage);
    touch(meta);
    touch(p);
    p.page().init(p.id(), PageType::kFree, 0);
    p.page().h().next = meta.page().meta().free_head;
    meta.page().meta().free_head = p.id();
  }

  void commit() {
    if (pages_.empty()) return;
    std::string body;
    auto n = uint32_t(pages_.size());
    body.append(reinterpret_cast<char*>(&n), 4);
    for (auto& p : pages_) {
      PageId id = p.id();
      body.append(reinterpret_cast<char*>(&id), 4);
      p.page().append_image(&body);
    }
    Lsn lsn = t_->wal_->append(RecType::kImages, 0, 0, body);
    for (auto& p : pages_) p.mark_dirty(lsn);
    committed_ = true;
  }

 private:
  BTree* t_;
  std::vector<PageRef> pages_;
  bool committed_ = false;
};

// ---------------------------------------------------------------- lookups

void BTree::create() {
  Smo smo(this);
  PageRef meta = pool_->create(kMetaPage), root = pool_->create(kRootPage);
  meta.page().init(kMetaPage, PageType::kMeta, 0);
  meta.page().meta() = {2, kNoPage};
  root.page().init(kRootPage, PageType::kLeaf, 0);
  smo.touch(meta);
  smo.touch(root);
  smo.commit();
}

PageRef BTree::find_leaf(std::string_view key) {
  PageRef n = pool_->fetch(kRootPage);
  while (!n.page().leaf()) n = pool_->fetch(n.page().child(n.page().child_index(key)));
  return n;
}

std::optional<std::string> BTree::get(std::string_view key) {
  std::shared_lock tree(latch_);
  PageRef leaf = find_leaf(key);
  std::shared_lock l(leaf.latch());
  auto [i, found] = leaf.page().find(key);
  if (!found) return std::nullopt;
  return std::string(leaf.page().value(i));
}

bool BTree::next_batch(std::string_view lo, bool after, size_t max, Entries* out) {
  std::shared_lock tree(latch_);
  PageRef leaf = find_leaf(lo);
  std::shared_lock l(leaf.latch());
  auto [i, found] = leaf.page().find(lo);
  if (found && after) i++;
  for (;;) {
    Page p = leaf.page();
    for (; i < p.size(); i++) {
      if (out->size() == max) return true;
      out->emplace_back(p.key(i), p.value(i));
    }
    PageId next = p.h().next;
    if (next == kNoPage) return false;
    // Let go of this leaf before latching the next, so that no thread ever
    // holds two leaf latches. The sibling cannot be merged away in between:
    // that would need the tree latch exclusively.
    l.unlock();
    leaf = pool_->fetch(next);
    l = std::shared_lock(leaf.latch());
    i = 0;
  }
}

// ---------------------------------------------------------------- changes

// The page has already been changed in memory. That is safe because it is
// pinned: it cannot reach the disk before this record does.
void BTree::log_update(const LogCtx& ctx, const PageRef& leaf, UpdateRec rec) {
  rec.page = leaf.id();
  rec.undo_next = ctx.undo_next;
  std::string image;
  // A crash can tear a 4 KiB write in half, and a small redo record cannot
  // repair a torn page. So the first change to each page after a checkpoint
  // logs the entire page.
  if (leaf.page().h().lsn <= checkpoint_->load(std::memory_order_acquire)) {
    leaf.page().append_image(&image);
    rec.has_image = true;
    rec.image = image;
    rec.value = {};
  }
  Lsn lsn;
  try {
    lsn = wal_->append(ctx.clr ? RecType::kClr : RecType::kUpdate, ctx.txn, *ctx.last,
                       rec.encode());
  } catch (...) {
    wal_->poison();
    throw;
  }
  // Under the tree latch, so a checkpoint sees both or neither.
  if (!*ctx.first) *ctx.first = lsn;
  *ctx.last = lsn;
  leaf.mark_dirty(lsn);
}

void BTree::put(const LogCtx& ctx, std::string_view key, std::string_view value) {
  for (;;) {
    {
      std::shared_lock tree(latch_);
      PageRef leaf = find_leaf(key);
      std::unique_lock l(leaf.latch());
      Page p = leaf.page();
      if (p.fits(key, value)) {
        UpdateRec rec{};
        rec.is_put = true;
        rec.key = key;
        rec.value = value;
        auto [i, found] = p.find(key);
        std::string old;
        if (found && !ctx.clr) old = p.value(i);
        rec.had_old = found;
        rec.old = old;
        p.put(key, value);
        log_update(ctx, leaf, rec);
        return;
      }
    }
    make_room(key, value);  // then start over: another thread may get in first
  }
}

bool BTree::del(const LogCtx& ctx, std::string_view key) {
  {
    std::shared_lock tree(latch_);
    PageRef leaf = find_leaf(key);
    std::unique_lock l(leaf.latch());
    Page p = leaf.page();
    auto [i, found] = p.find(key);
    if (!found) return false;
    UpdateRec rec{};
    rec.key = key;
    std::string old;
    if (!ctx.clr) old = p.value(i);
    rec.had_old = true;
    rec.old = old;
    p.erase_at(i);
    log_update(ctx, leaf, rec);
    if (p.used_bytes() >= kUnderfull || leaf.id() == kRootPage) return true;
  }
  merge_around(key);
  return true;
}

// ---------------------------------------------------------------- split

// Walk down with the tree latched exclusively, splitting every node on the
// path that could not take one more separator. A parent therefore always has
// room when its child splits, and nothing ever has to propagate back up.
void BTree::make_room(std::string_view key, std::string_view value) {
  std::unique_lock tree(latch_);
  Smo smo(this);
  auto full = [&](const Page& p) {
    return p.leaf() ? !p.fits(key, value) : p.free_bytes() < kMaxSeparatorCell;
  };

  PageRef node = pool_->fetch(kRootPage);
  if (full(node.page())) {
    // Grow at the top: move the root's contents to a new child. The root's
    // page id never changes, so no pointer to it needs updating.
    Page root = node.page();
    PageRef child = smo.alloc(root.h().type, root.h().level);
    smo.touch(node);
    std::memcpy(child.page().data(), root.data(), kPageSize);
    child.page().h().id = child.id();
    uint8_t level = root.h().level;
    root.init(kRootPage, PageType::kInternal, uint8_t(level + 1));
    root.h().next = child.id();
  }
  while (!node.page().leaf()) {
    PageRef child = pool_->fetch(node.page().child(node.page().child_index(key)));
    if (full(child.page())) child = split_child(smo, node, std::move(child), key);
    node = std::move(child);
  }
  smo.commit();
}

// Splits `node`; returns whichever half covers `key`.
PageRef BTree::split_child(Smo& smo, const PageRef& parent, PageRef node, std::string_view key) {
  Page l = node.page();
  PageRef right = smo.alloc(l.h().type, l.h().level);
  smo.touch(node);
  smo.touch(parent);
  Page r = right.page();
  int n = l.size(), from;  // cells [from, n) move to the right
  std::string sep;

  if (l.leaf() && l.h().next == kNoPage && key > l.key(n - 1)) {
    // Appending at the far end, as when loading sorted data: leave the left
    // page full instead of splitting it into two half-empty ones.
    from = n;
    sep = separator(l.key(n - 1), key);
  } else {
    size_t half = l.used_bytes() / 2, seen = 0;
    for (from = 0; from < n - 1 && seen < half; from++)
      seen += Page::cell_bytes(l.key(from), l.value(from)) + 2;
    from = std::max(from, 1);
    sep = l.leaf() ? separator(l.key(from - 1), l.key(from)) : std::string(l.key(from));
  }
  int first = from;
  if (!l.leaf()) {
    // The middle key moves up instead of being copied; its child becomes the
    // leftmost child on the right.
    r.h().next = l.child(from + 1);
    first = from + 1;
  }
  for (int i = first; i < n; i++) r.insert_at(i - first, l.key(i), l.value(i));
  for (int i = n - 1; i >= from; i--) l.erase_at(i);
  if (l.leaf()) {
    r.h().next = l.h().next;
    l.h().next = right.id();
  }
  Page p = parent.page();
  p.insert_at(p.find(sep).first, sep, Page::child_value(right.id()));
  return key >= sep ? std::move(right) : std::move(node);
}

// ---------------------------------------------------------------- merge

// Fold underfull nodes on the path to `key` into a sibling, bottom up.
void BTree::merge_around(std::string_view key) {
  std::unique_lock tree(latch_);
  Smo smo(this);
  std::vector<PageRef> path;
  path.push_back(pool_->fetch(kRootPage));
  while (!path.back().page().leaf()) {
    Page p = path.back().page();
    path.push_back(pool_->fetch(p.child(p.child_index(key))));
  }

  for (size_t d = path.size() - 1; d > 0; d--) {
    if (path[d].page().used_bytes() >= kUnderfull) break;
    Page parent = path[d - 1].page();
    if (parent.size() == 0) break;  // an only child has nobody to merge with
    int i = parent.child_index(key);
    int li = i < parent.size() ? i : i - 1;  // merge children li and li + 1
    PageRef left = pool_->fetch(parent.child(li)), right = pool_->fetch(parent.child(li + 1));
    Page l = left.page(), r = right.page();
    std::string sep(parent.key(li));
    size_t need = l.used_bytes() + r.used_bytes();
    if (!l.leaf()) need += Page::cell_bytes(sep, Page::child_value(0)) + 2;
    if (need > Page::kPayload) break;

    smo.touch(left);
    smo.touch(path[d - 1]);
    if (l.leaf()) l.h().next = r.h().next;
    else l.insert_at(l.size(), sep, Page::child_value(r.h().next));
    for (int c = 0; c < r.size(); c++) l.insert_at(l.size(), r.key(c), r.value(c));
    parent.erase_at(li);
    smo.free(right);
  }

  // A root with a single child is a wasted level: pull the child up.
  for (;;) {
    Page root = path[0].page();
    if (root.leaf() || root.size() > 0) break;
    PageRef only = pool_->fetch(root.child(0));
    smo.touch(path[0]);
    std::memcpy(root.data(), only.page().data(), kPageSize);
    root.h().id = kRootPage;
    smo.free(only);
  }
  smo.commit();
}

// ---------------------------------------------------------------- redo

void BTree::redo(const Record& r) {
  if (r.h.type == RecType::kImages) {
    Reader in(r.body);
    for (auto n = in.fixed<uint32_t>(); n > 0; n--) {
      PageRef p = pool_->fetch_for_redo(in.fixed<PageId>());
      char scratch[kPageSize];
      bool stale = p.page().h().lsn < r.h.lsn;
      restore_image(stale ? p.page() : Page(scratch), &in);
      if (stale) p.mark_dirty(r.h.lsn);
    }
    return;
  }
  UpdateRec u = UpdateRec::decode(r.body);
  PageRef ref = pool_->fetch_for_redo(u.page);
  Page p = ref.page();
  if (p.h().lsn >= r.h.lsn) return;  // the change had already reached the disk
  if (u.has_image) {
    Reader in(u.image);
    restore_image(p, &in);
  } else if (p.h().type != PageType::kLeaf) {
    throw Corruption("redo: page " + std::to_string(u.page) + " is damaged");
  } else if (u.is_put) {
    p.put(u.key, u.value);
  } else {
    p.erase(u.key);
  }
  ref.mark_dirty(r.h.lsn);
}

// ---------------------------------------------------------------- checks

struct BTree::Walk {
  uint32_t reached = 0;
  PageId prev_leaf = kNoPage, expect_next = kNoPage;
};

void BTree::verify_node(PageId id, int level, const std::string* lo, const std::string* hi,
                        Walk* w) {
  auto bad = [&](const char* why) {
    throw Corruption("page " + std::to_string(id) + ": " + why);
  };
  PageRef ref = pool_->fetch(id);
  Page p = ref.page();
  w->reached++;
  if (p.h().level != level || p.leaf() != (level == 0)) bad("wrong level");
  size_t cells = 0;
  for (int i = 0; i < p.size(); i++) {
    if (i && p.key(i - 1) >= p.key(i)) bad("keys out of order");
    if (lo && p.key(i) < *lo) bad("key below its range");
    if (hi && p.key(i) >= *hi) bad("key above its range");
    cells += Page::cell_bytes(p.key(i), p.value(i)) + 2;
  }
  if (cells != p.used_bytes()) bad("space accounting is off");
  if (p.leaf()) {
    if (w->prev_leaf != kNoPage && w->expect_next != id) bad("broken leaf chain");
    w->prev_leaf = id;
    w->expect_next = p.h().next;
    return;
  }
  for (int i = 0; i <= p.size(); i++) {
    std::string a, b;
    if (i > 0) a = p.key(i - 1);
    if (i < p.size()) b = p.key(i);
    verify_node(p.child(i), level - 1, i > 0 ? &a : lo, i < p.size() ? &b : hi, w);
  }
}

void BTree::verify() {
  std::unique_lock tree(latch_);
  Walk w;
  verify_node(kRootPage, pool_->fetch(kRootPage).page().h().level, nullptr, nullptr, &w);
  if (w.expect_next != kNoPage) throw Corruption("the leaf chain does not end");
  PageRef meta = pool_->fetch(kMetaPage);
  uint32_t free_pages = 0, total = meta.page().meta().page_count;
  for (PageId f = meta.page().meta().free_head; f != kNoPage; free_pages++) {
    PageRef p = pool_->fetch(f);
    if (p.page().h().type != PageType::kFree || free_pages > total)
      throw Corruption("bad free list");
    f = p.page().h().next;
  }
  if (1 + w.reached + free_pages != total) throw Corruption("leaked pages");
}

void BTree::shape(uint32_t* pages, uint32_t* free_pages, uint32_t* height) {
  std::unique_lock tree(latch_);
  PageRef meta = pool_->fetch(kMetaPage);
  *pages = meta.page().meta().page_count;
  *free_pages = 0;
  for (PageId f = meta.page().meta().free_head; f != kNoPage; ++*free_pages)
    f = pool_->fetch(f).page().h().next;
  *height = pool_->fetch(kRootPage).page().h().level + 1u;
}

}  // namespace pagedb
