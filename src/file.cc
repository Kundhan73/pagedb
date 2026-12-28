#include "file.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>

#include "pagedb/db.h"

namespace pagedb {
namespace {

[[noreturn]] void fail(const std::string& what) {
  throw IoError(what + ": " + std::strerror(errno));
}

void sync_fd(int fd) {
#ifdef __APPLE__
  // On macOS fsync() only reaches the drive's volatile cache. F_FULLFSYNC
  // also flushes that cache, but some filesystems do not support it.
  if (::fcntl(fd, F_FULLFSYNC) == 0) return;
  if (::fsync(fd) != 0) fail("fsync");
#else
  if (::fdatasync(fd) != 0) fail("fdatasync");
#endif
}

class PosixFile : public File {
 public:
  explicit PosixFile(int fd) : fd_(fd) {}
  ~PosixFile() override { ::close(fd_); }

  size_t read(uint64_t off, void* buf, size_t n) override {
    size_t got = 0;
    while (got < n) {
      ssize_t r = ::pread(fd_, static_cast<char*>(buf) + got, n - got, off_t(off + got));
      if (r < 0 && errno == EINTR) continue;
      if (r < 0) fail("pread");
      if (r == 0) break;
      got += size_t(r);
    }
    return got;
  }
  void write(uint64_t off, const void* buf, size_t n) override {
    for (size_t put = 0; put < n;) {
      ssize_t r = ::pwrite(fd_, static_cast<const char*>(buf) + put, n - put, off_t(off + put));
      if (r < 0 && errno == EINTR) continue;
      if (r < 0) fail("pwrite");
      put += size_t(r);
    }
  }
  void sync() override { sync_fd(fd_); }
  void truncate(uint64_t size) override {
    if (::ftruncate(fd_, off_t(size)) != 0) fail("ftruncate");
  }
  uint64_t size() override {
    struct stat st;
    if (::fstat(fd_, &st) != 0) fail("fstat");
    return uint64_t(st.st_size);
  }

 private:
  int fd_;
};

class PosixFs : public Fs {
 public:
  explicit PosixFs(const std::string& dir) : dir_(dir) {
    if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) fail("mkdir " + dir);
    dirfd_ = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd_ < 0) fail("open " + dir);
    // Two processes on one database would corrupt it.
    if (::flock(dirfd_, LOCK_EX | LOCK_NB) != 0) {
      ::close(dirfd_);
      throw IoError("database is already open: " + dir);
    }
  }
  ~PosixFs() override { ::close(dirfd_); }

  std::shared_ptr<File> open(const std::string& name, bool truncate) override {
    int fd = ::openat(dirfd_, name.c_str(),
                      O_RDWR | O_CREAT | O_CLOEXEC | (truncate ? O_TRUNC : 0), 0644);
    if (fd < 0) fail("open " + name);
    return std::make_shared<PosixFile>(fd);
  }
  bool exists(const std::string& name) override {
    return ::faccessat(dirfd_, name.c_str(), F_OK, 0) == 0;
  }
  void remove(const std::string& name) override {
    if (::unlinkat(dirfd_, name.c_str(), 0) != 0) fail("unlink " + name);
  }
  void rename(const std::string& from, const std::string& to) override {
    if (::renameat(dirfd_, from.c_str(), dirfd_, to.c_str()) != 0) fail("rename " + from);
  }
  std::vector<std::string> list() override {
    std::vector<std::string> out;
    DIR* d = ::opendir(dir_.c_str());
    if (!d) fail("opendir " + dir_);
    while (dirent* e = ::readdir(d))
      if (e->d_name[0] != '.') out.emplace_back(e->d_name);
    ::closedir(d);
    return out;
  }
  void sync_dir() override {
    if (::fsync(dirfd_) != 0) fail("fsync directory");
  }

 private:
  std::string dir_;
  int dirfd_;
};

// CRC-32C, eight bytes at a time (slicing-by-8).
constexpr auto kCrcTables = [] {
  std::array<std::array<uint32_t, 256>, 8> t{};
  for (uint32_t i = 0; i < 256; i++) {
    uint32_t c = i;
    for (int k = 0; k < 8; k++) c = (c >> 1) ^ (c & 1 ? 0x82F63B78u : 0);
    t[0][i] = c;
  }
  for (size_t s = 1; s < 8; s++)
    for (size_t i = 0; i < 256; i++) t[s][i] = (t[s - 1][i] >> 8) ^ t[0][t[s - 1][i] & 0xFF];
  return t;
}();

}  // namespace

std::shared_ptr<Fs> make_posix_fs(const std::string& dir) {
  return std::make_shared<PosixFs>(dir);
}

uint32_t crc32c(const void* data, size_t n, uint32_t seed) {
  const auto& t = kCrcTables;
  auto p = static_cast<const unsigned char*>(data);
  uint32_t c = ~seed;
  for (; n >= 8; n -= 8, p += 8) {
    uint32_t lo, hi;
    std::memcpy(&lo, p, 4);
    std::memcpy(&hi, p + 4, 4);
    lo ^= c;
    c = t[7][lo & 0xFF] ^ t[6][(lo >> 8) & 0xFF] ^ t[5][(lo >> 16) & 0xFF] ^ t[4][lo >> 24] ^
        t[3][hi & 0xFF] ^ t[2][(hi >> 8) & 0xFF] ^ t[1][(hi >> 16) & 0xFF] ^ t[0][hi >> 24];
  }
  while (n--) c = (c >> 8) ^ t[0][(c ^ *p++) & 0xFF];
  return ~c;
}

}  // namespace pagedb
