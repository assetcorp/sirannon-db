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
const uint8_t kStoredSinceRecord = kBacklog;
const uint8_t kUntouched = 0x40;
const uint8_t kUnverified = 0x80;

const uint32_t kMapHeaderBytes = 4096;
const uint32_t kMapBlockPages = 4096;
const uint32_t kChunks = 21;
const uint32_t kMaxPages = 0xfffff000u;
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

struct MapHeader {
  uint32_t page_size;
  uint8_t file_start[kFileStartBytes];
  bool clean;
  bool replaced;
  uint64_t removals;
};

int ReadMapHeader(sqlite3_file* file, MapHeader* header);

struct PageCounts {
  int64_t pages;
  int64_t stored;
  int64_t cached;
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
  uint32_t FreeUnitPages() const {
    uint32_t size = PageSize();
    return size == 0 || size >= SIRANNON_FREE_UNIT_BYTES ? 1 : SIRANNON_FREE_UNIT_BYTES / size;
  }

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

  bool TakeChanges(MapBlocks* blocks);
  void KeepChanges(const MapBlocks& blocks);
  int WriteChanges(const MapBlocks& blocks);
  int WriteHeader(bool clean, bool replaced = false);
  int Sync();
  uint64_t Removals() const { return removals.load(std::memory_order_seq_cst); }
  void NoteRemoval() { removals.fetch_add(1, std::memory_order_seq_cst); }
  int ShareRemoval();
  int NoteWritten(uint32_t first, uint32_t last);

private:
  struct Place {
    uint32_t chunk;
    uint32_t offset;
  };

  static uint32_t ChunkStart(uint32_t chunk) { return ((1u << chunk) - 1) * kMapBlockPages; }
  static Place PlaceOf(uint32_t index);
  std::atomic<uint8_t>* Slot(uint32_t page) const;
  std::atomic<uint8_t>& ChangedBlock(uint32_t index) const;
  int CreateDurably();
  int EnsureChunks(uint32_t pages);
  void Count(uint32_t page, uint8_t before, uint8_t after);
  void CountUnit(uint32_t page, bool arrives);
  void MarkChanged(uint32_t page);

  sqlite3_vfs* vfs;
  sqlite3_file* file = nullptr;
  sqlite3_filename name = nullptr;
  bool loaded_clean = true;
  std::atomic<uint32_t> page_size{0};
  std::atomic<uint32_t> page_count{0};
  uint8_t file_start[kFileStartBytes] = {0};
  std::atomic<std::atomic<uint8_t>*> chunks[kChunks] = {};
  std::atomic<uint8_t>* changed[kChunks] = {};
  std::atomic<uint8_t>* unit_pages[kChunks] = {};
  std::atomic<int64_t> units{0};
  std::atomic<int64_t> counts[8] = {};
  std::atomic<int64_t> backlog{0};
  std::atomic<uint64_t> removals{0};
  std::mutex values_mutex;
  std::mutex header_mutex;
};

}  // namespace sirannon
