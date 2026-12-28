// The only layer that touches the operating system. Tests replace it with a
// simulated disk that loses and tears unsynced writes (tests/sim_fs.h).
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pagedb {

class File {
 public:
  virtual ~File() = default;
  virtual size_t read(uint64_t off, void* buf, size_t n) = 0;  // short at EOF
  virtual void write(uint64_t off, const void* buf, size_t n) = 0;
  virtual void sync() = 0;  // returns once the data would survive power loss
  virtual void truncate(uint64_t size) = 0;
  virtual uint64_t size() = 0;
};

class Fs {
 public:
  virtual ~Fs() = default;
  virtual std::shared_ptr<File> open(const std::string& name, bool truncate) = 0;
  virtual bool exists(const std::string& name) = 0;
  virtual void remove(const std::string& name) = 0;
  virtual void rename(const std::string& from, const std::string& to) = 0;
  virtual std::vector<std::string> list() = 0;
  virtual void sync_dir() = 0;  // makes creates, renames and removes durable
};

std::shared_ptr<Fs> make_posix_fs(const std::string& dir);

uint32_t crc32c(const void* data, size_t n, uint32_t seed = 0);

}  // namespace pagedb
