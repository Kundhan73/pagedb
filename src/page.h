// 4 KiB slotted page, shared by every page type.
//
//   0        32          lower          upper              4096
//   | header | slots --> |  free space  | <-- cells        |
//
// A slot is the 16-bit offset of a cell; slots are kept in key order, so
// inserting moves 2-byte slots and never the cells. A cell is
// [klen u16][vlen u16][key][value]; in internal nodes the value is a child id.
// Integers are stored in host byte order (little-endian on x86-64 and arm64).
#pragma once

#include <cassert>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>

#include "file.h"

namespace pagedb {

using PageId = uint32_t;
using Lsn = uint64_t;  // log sequence number: byte position in the log

constexpr size_t kPageSize = 4096;
constexpr PageId kMetaPage = 0;
constexpr PageId kRootPage = 1;  // the root never moves
constexpr PageId kNoPage = ~0u;

enum class PageType : uint8_t { kInvalid = 0, kMeta, kInternal, kLeaf, kFree };

struct PageHeader {
  uint32_t crc;    // of the rest of the page; set when it is written out
  PageType type;
  uint8_t level;   // 0 for leaves
  uint16_t nslots;
  Lsn lsn;         // last log record applied to this page
  uint16_t lower, upper;
  uint16_t frag;   // dead bytes among the cells
  uint16_t pad;
  PageId next;     // leaf: right sibling; internal: leftmost child; free: next free
  PageId id;       // catches writes that landed in the wrong place
};
static_assert(sizeof(PageHeader) == 32);

struct MetaBody {
  PageId page_count;  // pages ever allocated, including this one
  PageId free_head;   // kNoPage if none
};

// A view over a page's bytes; copying it does not copy the page.
class Page {
 public:
  static constexpr size_t kPayload = kPageSize - sizeof(PageHeader);

  explicit Page(char* d) : d_(d) {}
  char* data() const { return d_; }
  PageHeader& h() const { return *reinterpret_cast<PageHeader*>(d_); }
  MetaBody& meta() const { return *reinterpret_cast<MetaBody*>(d_ + sizeof(PageHeader)); }

  void init(PageId id, PageType type, uint8_t level) const {
    std::memset(d_, 0, kPageSize);
    h().type = type;
    h().level = level;
    h().id = id;
    h().next = kNoPage;
    h().lower = sizeof(PageHeader) + (type == PageType::kMeta ? sizeof(MetaBody) : 0);
    h().upper = kPageSize;
  }

  bool leaf() const { return h().type == PageType::kLeaf; }
  int size() const { return h().nslots; }
  size_t free_bytes() const { return size_t(h().upper - h().lower) + h().frag; }
  size_t used_bytes() const { return kPayload - free_bytes(); }

  std::string_view key(int i) const {
    const char* c = cell(i);
    return {c + 4, u16(c)};
  }
  std::string_view value(int i) const {
    const char* c = cell(i);
    return {c + 4 + u16(c), u16(c + 2)};
  }
  static size_t cell_bytes(std::string_view k, std::string_view v) {
    return 4 + k.size() + v.size();
  }

  // First slot whose key is >= k, and whether it is equal.
  std::pair<int, bool> find(std::string_view k) const {
    int lo = 0, hi = size();
    while (lo < hi) {
      int mid = (lo + hi) / 2;
      int c = key(mid).compare(k);
      if (c == 0) return {mid, true};
      if (c < 0) lo = mid + 1; else hi = mid;
    }
    return {lo, false};
  }

  // Would storing k=v (replacing any old value) fit, compacting if needed?
  bool fits(std::string_view k, std::string_view v) const {
    auto [i, found] = find(k);
    size_t avail = free_bytes();
    if (found) return cell_bytes(k, v) <= avail + cell_bytes(key(i), value(i));
    return cell_bytes(k, v) + 2 <= avail;
  }

  void insert_at(int i, std::string_view k, std::string_view v) const {
    size_t n = cell_bytes(k, v);
    assert(n + 2 <= free_bytes());
    if (size_t(h().upper - h().lower) < n + 2) compact();
    h().upper = uint16_t(h().upper - n);
    char* c = d_ + h().upper;
    put_u16(c, uint16_t(k.size()));
    put_u16(c + 2, uint16_t(v.size()));
    std::memcpy(c + 4, k.data(), k.size());
    std::memcpy(c + 4 + k.size(), v.data(), v.size());
    std::memmove(slot(i + 1), slot(i), size_t(size() - i) * 2);
    put_u16(slot(i), h().upper);
    h().nslots++;
    h().lower += 2;
  }
  void erase_at(int i) const {
    h().frag = uint16_t(h().frag + cell_bytes(key(i), value(i)));
    std::memmove(slot(i), slot(i + 1), size_t(size() - i - 1) * 2);
    h().nslots--;
    h().lower -= 2;
  }
  // Redo and undo go through these too. They address by key, not by slot, so
  // they do not depend on the physical layout of the page.
  void put(std::string_view k, std::string_view v) const {
    auto [i, found] = find(k);
    if (found && value(i).size() == v.size()) {
      std::memcpy(const_cast<char*>(value(i).data()), v.data(), v.size());
      return;
    }
    if (found) erase_at(i);
    insert_at(i, k, v);
  }
  bool erase(std::string_view k) const {
    auto [i, found] = find(k);
    if (found) erase_at(i);
    return found;
  }

  // Internal nodes: child 0 is h().next; child i+1 covers keys >= key(i).
  PageId child(int i) const {
    if (i == 0) return h().next;
    PageId id;
    std::memcpy(&id, value(i - 1).data(), sizeof id);
    return id;
  }
  int child_index(std::string_view k) const {
    auto [i, found] = find(k);
    return found ? i + 1 : i;
  }
  static std::string child_value(PageId id) {
    return std::string(reinterpret_cast<const char*>(&id), sizeof id);
  }

  void seal() const { h().crc = checksum(); }
  bool valid(PageId id) const {
    return h().type != PageType::kInvalid && h().id == id && h().crc == checksum();
  }

  // Page images in the log leave out the free space in the middle.
  void append_image(std::string* out) const {
    uint16_t ends[2] = {h().lower, h().upper};
    out->append(reinterpret_cast<char*>(ends), sizeof ends);
    out->append(d_, ends[0]);
    out->append(d_ + ends[1], kPageSize - ends[1]);
  }

 private:
  static uint16_t u16(const char* p) { uint16_t v; std::memcpy(&v, p, 2); return v; }
  static void put_u16(char* p, uint16_t v) { std::memcpy(p, &v, 2); }
  char* slot(int i) const { return d_ + sizeof(PageHeader) + size_t(i) * 2; }
  char* cell(int i) const { return d_ + u16(slot(i)); }
  uint32_t checksum() const { return crc32c(d_ + 4, kPageSize - 4); }

  void compact() const {
    char tmp[kPageSize];
    size_t top = kPageSize;
    for (int i = 0; i < size(); i++) {
      size_t n = cell_bytes(key(i), value(i));
      top -= n;
      std::memcpy(tmp + top, cell(i), n);
      put_u16(slot(i), uint16_t(top));
    }
    std::memcpy(d_ + top, tmp + top, kPageSize - top);
    h().upper = uint16_t(top);
    h().frag = 0;
  }

  char* d_;
};

}  // namespace pagedb
