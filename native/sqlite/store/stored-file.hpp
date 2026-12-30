#pragma once

namespace sirannon {

const char kStoredFileMagic[kFileStartBytes + 1] = "SIRANNON STORED\n";
const int kPageAbsentLocally = SQLITE_IOERR_VNODE;
const int kStoreUnavailable = SQLITE_IOERR_AUTH;
const int kSpaceNotFreed = SQLITE_IOERR_CORRUPTFS;
const uint32_t kLogFramesOffset = 16;
const uint32_t kLogBackfillOffset = 96;
const int kCheckpointLock = 1;

enum OpenMode { kOpenRecorded = 0, kOpenLocalFile = 1, kOpenRoot = 2, kOpenEmpty = 3 };

struct CollectedPages {
  std::vector<uint32_t> pages;
  std::vector<uint8_t> digests;
  std::vector<uint8_t> interior;
  std::vector<uint8_t> data;
};

struct StoredFileStatus {
  PageCounts counts;
  uint32_t page_size;
  int64_t log_frames;
  int64_t log_frames_copied;
};

class StoredFile;

struct StoredConnection {
  sqlite3_file base;
  sqlite3_file* real;
  std::shared_ptr<StoredFile>* store;
  sqlite3* db;
  SirannonAheadState* ahead;
  bool shares_log;
  bool local_only;
};

class StoredFile {
public:
  StoredFile(sqlite3_vfs* vfs, std::string path) : vfs(vfs), path(std::move(path)), map(vfs) {}
  ~StoredFile();
  StoredFile(const StoredFile&) = delete;
  StoredFile& operator=(const StoredFile&) = delete;

  int Open(OpenMode mode, uint32_t page_size, uint32_t pages);
  int Close();
  int RestoreLocalFile();
  void Abandon();

  std::vector<uint32_t> TakeRequests();
  int Install(const uint32_t* pages, size_t count, const uint8_t* data, const uint8_t* digests, bool all_interior,
              uint8_t* failed);
  void Fail(const uint32_t* pages, size_t count, int code);
  int Collect(uint32_t limit, bool with_data, bool with_backlog, CollectedPages* result);
  void Describe(const uint32_t* pages, size_t count, const uint8_t* data, CollectedPages* result);
  void Settle(const uint32_t* pages, size_t count, bool stored);
  std::vector<uint32_t> Candidates(uint32_t limit, bool interior);
  int Remove(const uint32_t* pages, size_t count, const uint8_t* digests, uint32_t* removed);
  std::vector<uint32_t> FindAbsent(uint32_t from, uint32_t limit) const;
  int Flush(int flags = SQLITE_SYNC_NORMAL);
  bool Verified() const { return map.LoadedClean(); }
  bool HoldCheckpoints();
  void ReleaseCheckpoints();
  void LimitPending(int64_t pages);
  int BindCodec(sqlite3* db);
  StoredFileStatus Status();
  uint8_t StateOf(uint32_t page) const { return map.Get(page); }
  const std::string& Path() const { return path; }

  int Read(StoredConnection* connection, void* buffer, int size, sqlite3_int64 offset);
  int Write(StoredConnection* connection, const void* buffer, int size, sqlite3_int64 offset);
  int Truncate(StoredConnection* connection, sqlite3_int64 size);
  int LockLog(StoredConnection* connection, int offset, int count, int flags);
  void ShareLog(StoredConnection* connection, volatile void* region);
  void LeaveLog(StoredConnection* connection);
  bool ReadIfPresent(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size);

  std::function<void()> wake;

private:
  struct Miss {
    int waiters = 0;
    int error = 0;
    bool requested = false;
  };

  int OpenMain(bool create);
  int CreateMap(uint32_t page_size, uint32_t pages, uint8_t value);
  int WriteMagic();
  int Await(StoredConnection* connection, uint32_t first, uint32_t last);
  int AwaitRoom(StoredConnection* connection);
  bool Rescue(uint32_t page);
  int ReadFile(sqlite3_file* file, void* buffer, int size, sqlite3_int64 offset);
  int WriteFile(sqlite3_file* file, const void* buffer, int size, sqlite3_int64 offset);
  int MarkUnclean();
  bool IsInteriorPage(uint32_t page, const uint8_t* data, std::vector<uint8_t>* scratch);
  void Arrived(const uint32_t* pages, size_t count);
  bool Awaited(uint32_t page);
  int FreeRemoved(const std::vector<uint32_t>& pages, uint32_t* removed);

  sqlite3_vfs* vfs;
  std::string path;
  sqlite3_filename name = nullptr;
  sqlite3_file* main = nullptr;
  PageMap map;
  std::thread::id owner;
  std::atomic<bool> opened{false};
  std::atomic<bool> plain{false};
  std::atomic<bool> unclean{false};
  std::atomic<uint64_t> removals{0};
  std::mutex content_mutex;
  std::mutex record_mutex;
  std::mutex codec_mutex;
  void* codec = nullptr;
  std::mutex wait_mutex;
  std::condition_variable arrived;
  std::condition_variable room;
  std::atomic<int64_t> most_pending{0};
  std::unordered_map<uint32_t, Miss> misses;
  std::vector<uint32_t> requests;
  bool closed = false;
  uint32_t collect_from = 0;
  uint32_t candidate_from = 0;
  std::mutex log_mutex;
  const volatile uint8_t* log_index = nullptr;
  int log_shares = 0;
  bool checkpoints_held = false;
  bool checkpointing = false;
};

std::shared_ptr<StoredFile> FindStoredFile(const char* path);
bool RegisterStoredFile(const std::shared_ptr<StoredFile>& store);
void UnregisterStoredFile(const std::string& path);
int UseStoredFileLayer(sqlite3_vfs** real);
int CanonicalPath(sqlite3_vfs* vfs, const std::string& path, std::string* result);
int IsStoredFile(sqlite3_vfs* vfs, const std::string& path, bool* stored);
StoredConnection* StoredConnectionOf(sqlite3* db);

}  // namespace sirannon
