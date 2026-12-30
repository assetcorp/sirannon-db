#pragma once

namespace sirannon {

class SharedPageMap {
public:
  explicit SharedPageMap(sqlite3_vfs* vfs) : vfs(vfs) {}
  ~SharedPageMap();
  SharedPageMap(const SharedPageMap&) = delete;
  SharedPageMap& operator=(const SharedPageMap&) = delete;

  int Open(const std::string& path);
  int Refresh(MapHeader* header);
  MapHeader Latest();
  int IsOnDisk(uint32_t page, uint64_t removals, bool* present);

private:
  sqlite3_vfs* vfs;
  sqlite3_filename name = nullptr;
  sqlite3_file* file = nullptr;
  std::mutex mutex;
  MapHeader latest = {};
  std::unordered_map<uint32_t, std::vector<uint8_t>> blocks;
};

class ReadOnlyFile : public StoredFile {
public:
  ReadOnlyFile(sqlite3_vfs* vfs, std::string path) : StoredFile(vfs, path), pages(vfs), fetched(vfs, path) {}

  int Open(OpenMode mode, uint32_t page_size, uint32_t count) override;
  int Close() override { return SQLITE_OK; }
  int Install(const uint32_t* numbers, size_t count, const uint8_t* data, const uint8_t* digests, bool all_interior,
              uint64_t removals, uint8_t* failed) override;
  void KeepUnchanged(const uint32_t* numbers, size_t count, const uint8_t* digests, uint64_t removals,
                     uint8_t* kept) override;
  int ReadRemovals(uint64_t* removals) override;
  void LimitCache(int64_t bytes) override { fetched.Limit(bytes); }
  bool IsReplaced() override;
  int Admit(sqlite3_file* file) override;
  StoredFileStatus Status() override;

  int Read(StoredConnection* connection, void* buffer, int size, sqlite3_int64 offset) override;
  int Write(StoredConnection*, const void*, int, sqlite3_int64) override { return SQLITE_READONLY; }
  int Truncate(StoredConnection*, sqlite3_int64) override { return SQLITE_READONLY; }
  int Sync(int) override { return SQLITE_OK; }
  int LockLog(StoredConnection* connection, int offset, int count, int flags) override;
  bool ReadIfPresent(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size) override;

private:
  int ReadPage(StoredConnection* connection, uint32_t page, uint8_t* buffer, int size, int within);
  int ReadFromDisk(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size, int within, MapHeader header,
                   bool* read);

  SharedPageMap pages;
  FetchedPages fetched;
};

}  // namespace sirannon
