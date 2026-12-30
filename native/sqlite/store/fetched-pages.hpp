#pragma once

namespace sirannon {

class FetchedPages {
public:
  FetchedPages(sqlite3_vfs* vfs, std::string path) : vfs(vfs), path(std::move(path)) {}
  ~FetchedPages();
  FetchedPages(const FetchedPages&) = delete;
  FetchedPages& operator=(const FetchedPages&) = delete;

  int Read(uint32_t page, uint64_t removals, uint8_t* buffer, int size, int offset, bool* found);
  bool Holds(uint32_t page, uint64_t removals);
  int Add(uint32_t page, uint64_t removals, const uint8_t* data, uint32_t page_size, const uint8_t* digest);
  bool Keep(uint32_t page, uint64_t removals, const uint8_t* digest);
  void Limit(int64_t bytes);
  int64_t Count();

private:
  struct Slot {
    uint32_t page = 0;
    uint64_t removals = 0;
    bool referenced = false;
    uint8_t digest[SIRANNON_DIGEST_BYTES] = {0};
  };

  int Open();
  void Clear();
  size_t MostSlots() const;
  uint32_t TakeSlot(uint32_t page);

  sqlite3_vfs* vfs;
  std::string path;
  sqlite3_filename name = nullptr;
  sqlite3_file* file = nullptr;
  std::mutex mutex;
  std::vector<Slot> slots;
  std::unordered_map<uint32_t, uint32_t> places;
  uint32_t slot_bytes = 0;
  uint32_t next = 0;
  int64_t most_bytes = 0;
};

}  // namespace sirannon
