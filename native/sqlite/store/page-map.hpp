#pragma once

namespace sirannon {

enum PageState : uint8_t {
  kUnrecorded = 0,
  kAbsent = 1,
  kStored = 2,
  kPending = 3,
  kUploading = 4,
  kRemoving = 5,
};

const uint8_t kStateMask = 0x07;
const uint8_t kReferenced = 0x08;
const uint8_t kInterior = 0x10;
const uint8_t kBacklog = 0x20;
const uint8_t kUntouched = 0x40;
const uint8_t kUnverified = 0x80;

const uint32_t kMapHeaderBytes = 4096;
const uint32_t kMapBlockPages = 4096;
const uint32_t kChunkPages = 1u << 20;
const uint32_t kMaxChunks = 1u << 12;
const uint32_t kFileStartBytes = 16;
const uint32_t kLockByteOffset = 0x40000000;

inline bool IsPresent(uint8_t value) {
  uint8_t state = value & kStateMask;
  return state != kAbsent && state != kRemoving;
}

inline bool IsPending(uint8_t value) {
  uint8_t state = value & kStateMask;
  return state == kPending || state == kUploading || state == kUnrecorded;
}

struct PageCounts {
  int64_t pages;
  int64_t stored;
  int64_t pending;
  int64_t backlog;
};

using MapBlocks = std::vector<std::pair<uint32_t, std::vector<uint8_t>>>;

class PageMap {
public:
  explicit PageMap(sqlite3_vfs* vfs) : vfs(vfs) {}
  ~PageMap();
  PageMap(const PageMap&) = delete;
  PageMap& operator=(const PageMap&) = delete;

  int Open(const std::string& path, bool create);
  int Load(uint32_t pages);
  int Close();
  int Delete();

  uint32_t PageSize() const { return page_size.load(std::memory_order_acquire); }
  void SetPageSize(uint32_t size) { page_size.store(size, std::memory_order_release); }
  uint32_t PageCount() const { return page_count.load(std::memory_order_acquire); }
  uint32_t LockPage() const { return PageSize() == 0 ? 0 : kLockByteOffset / PageSize() + 1; }

  uint8_t Get(uint32_t page) const;
  void Set(uint32_t page, uint8_t value);
  bool Change(uint32_t page, uint8_t expected, uint8_t value);
  void Touch(uint32_t page);
  int CanFreeSpace();
  int Resize(uint32_t pages, uint8_t value);

  const uint8_t* FileStart() const { return file_start; }
  bool LoadedClean() const { return loaded_clean; }
  int SetFileStart(const uint8_t* bytes);
  PageCounts Counts() const;

  void TakeChanges(MapBlocks* blocks);
  void KeepChanges(const MapBlocks& blocks);
  int WriteChanges(const MapBlocks& blocks);
  int WriteHeader(bool clean);
  int Sync();

private:
  std::atomic<uint8_t>* Slot(uint32_t page) const;
  int EnsureChunks(uint32_t pages);
  void Count(uint8_t before, uint8_t after);
  void MarkChanged(uint32_t page);

  sqlite3_vfs* vfs;
  sqlite3_file* file = nullptr;
  sqlite3_filename name = nullptr;
  bool loaded_clean = true;
  std::atomic<uint32_t> page_size{0};
  std::atomic<uint32_t> page_count{0};
  uint8_t file_start[kFileStartBytes] = {0};
  std::atomic<std::atomic<uint8_t>*> chunks[kMaxChunks] = {};
  std::atomic<uint8_t>* changed[kMaxChunks] = {};
  std::atomic<int64_t> counts[8] = {};
  std::atomic<int64_t> backlog{0};
};

}  // namespace sirannon
