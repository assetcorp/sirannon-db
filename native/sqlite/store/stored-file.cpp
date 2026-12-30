namespace sirannon {

StoredFile::~StoredFile() {
  Abandon();
  if (main && main->pMethods) main->pMethods->xClose(main);
  sqlite3_free(main);
  if (name) sqlite3_free_filename(name);
  sirannon_store_codec_free(codec);
}

int StoredFile::OpenMain(bool create) {
  name = sqlite3_create_filename(path.c_str(), "", "", 0, nullptr);
  main = static_cast<sqlite3_file*>(sqlite3_malloc(vfs->szOsFile));
  if (!name || !main) return SQLITE_NOMEM;
  memset(main, 0, vfs->szOsFile);
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB | (create ? SQLITE_OPEN_CREATE : 0);
  int result = 0;
  int rc = vfs->xOpen(vfs, name, main, flags, &result);
  return rc == SQLITE_OK && (result & SQLITE_OPEN_READONLY) ? SQLITE_READONLY : rc;
}

int StoredFile::CreateMap(uint32_t page_size, uint32_t pages, uint8_t value) {
  int rc = map.Open(path + "-pages", true);
  if (rc != SQLITE_OK) return rc;
  if (map.CanFreeSpace() != SQLITE_OK || sirannon_store_allow_holes(main) != SQLITE_OK) return kSpaceNotFreed;
  map.SetPageSize(page_size);
  rc = map.Resize(pages, value);
  if (rc != SQLITE_OK) return rc;
  if (value != kAbsent && pages > 0) {
    uint8_t start[kFileStartBytes];
    rc = main->pMethods->xRead(main, start, kFileStartBytes, 0);
    if (rc == SQLITE_OK) rc = map.SetFileStart(start);
    if (rc != SQLITE_OK) return rc;
  }
  MapBlocks blocks;
  map.TakeChanges(&blocks);
  rc = map.WriteChanges(blocks);
  if (rc == SQLITE_OK) rc = map.WriteHeader(true);
  return rc == SQLITE_OK ? map.Sync() : rc;
}

int StoredFile::WriteMagic() {
  int rc = main->pMethods->xWrite(main, kStoredFileMagic, kFileStartBytes, 0);
  return rc == SQLITE_OK ? main->pMethods->xSync(main, SQLITE_SYNC_NORMAL) : rc;
}

int StoredFile::LockAlone() {
  int rc = main->pMethods->xLock(main, SQLITE_LOCK_SHARED);
  return rc == SQLITE_OK ? main->pMethods->xLock(main, SQLITE_LOCK_EXCLUSIVE) : rc;
}

int StoredFile::Open(OpenMode mode, uint32_t page_size, uint32_t pages) {
  owner = std::this_thread::get_id();
  int rc = OpenMain(mode != kOpenRecorded && mode != kOpenLocalFile);
  if (rc != SQLITE_OK) return rc;
  sqlite3_int64 size = 0;
  rc = main->pMethods->xFileSize(main, &size);
  if (rc != SQLITE_OK) return rc;
  if (mode == kOpenRecorded) {
    rc = map.Open(path + "-pages", false);
    if (rc == SQLITE_OK) rc = map.Load(0);
    if (rc == SQLITE_OK && map.PageSize() == 0) {
      if (size > 0) rc = main->pMethods->xTruncate(main, 0);
      size = 0;
    } else if (rc == SQLITE_OK) {
      rc = map.Load(uint32_t(size / map.PageSize()));
    }
  } else if (mode == kOpenRoot) {
    rc = CreateMap(page_size, pages, kAbsent);
    if (rc == SQLITE_OK) rc = main->pMethods->xTruncate(main, 0);
    if (rc == SQLITE_OK) rc = main->pMethods->xTruncate(main, sqlite3_int64(pages) * page_size);
  } else if (mode == kOpenEmpty) {
    if (size > 0) return SQLITE_MISUSE;
    rc = CreateMap(0, 0, kPending);
  } else {
    if (page_size == 0) return SQLITE_MISUSE;
    pages = uint32_t(size / page_size);
    rc = LockAlone();
    if (rc == SQLITE_OK) rc = CreateMap(page_size, pages, kPending | kBacklog);
  }
  if (rc == SQLITE_OK && (size > 0 || mode == kOpenRoot)) rc = WriteMagic();
  if (rc == SQLITE_OK && mode == kOpenRoot) FreeGaps({1});
  if (rc == SQLITE_OK && mode == kOpenLocalFile) rc = main->pMethods->xUnlock(main, SQLITE_LOCK_NONE);
  opened = rc == SQLITE_OK;
  return rc;
}

int StoredFile::Close() {
  Abandon();
  if (!opened) return SQLITE_OK;
  int rc = plain ? SQLITE_OK : Flush();
  std::scoped_lock lock(content_mutex, record_mutex);
  opened = false;
  if (!plain && rc == SQLITE_OK && unclean) {
    rc = map.WriteHeader(true);
    if (rc == SQLITE_OK) rc = map.Sync();
  }
  map.Close();
  main->pMethods->xClose(main);
  sqlite3_free(main);
  main = nullptr;
  return rc;
}

void StoredFile::Abandon() {
  std::lock_guard<std::mutex> lock(wait_mutex);
  closed = true;
  wake = nullptr;
  arrived.notify_all();
  room.notify_all();
}

int StoredFile::RestoreLocalFile() {
  std::lock_guard<std::mutex> lock(content_mutex);
  uint32_t pages = map.PageCount();
  for (uint32_t page = 1; page <= pages; page++) {
    if (!IsPresent(map.Get(page))) return SQLITE_MISUSE;
  }
  if (pages > 0) {
    int rc = main->pMethods->xWrite(main, map.FileStart(), kFileStartBytes, 0);
    if (rc == SQLITE_OK) rc = main->pMethods->xSync(main, SQLITE_SYNC_NORMAL);
    if (rc != SQLITE_OK) return rc;
  }
  plain = true;
  std::lock_guard<std::mutex> records(record_mutex);
  int rc = map.WriteHeader(map.LoadedClean(), true);
  return rc == SQLITE_OK ? map.Delete() : rc;
}

int StoredFile::MarkUnclean() {
  if (unclean || plain) return SQLITE_OK;
  int rc = map.WriteHeader(false);
  if (rc == SQLITE_OK) rc = map.Sync();
  if (rc == SQLITE_OK) unclean = true;
  return rc;
}

int StoredFile::Flush(int flags) {
  std::vector<uint32_t> written;
  {
    std::lock_guard<std::mutex> lock(gaps_mutex);
    written.swap(beside_gaps);
  }
  int rc = FlushRecords(flags);
  if (rc == SQLITE_OK) {
    FreeGaps(std::move(written));
  } else {
    std::lock_guard<std::mutex> lock(gaps_mutex);
    beside_gaps.insert(beside_gaps.end(), written.begin(), written.end());
  }
  return rc;
}

int StoredFile::FlushRecords(int flags) {
  std::lock_guard<std::mutex> lock(record_mutex);
  if (!opened) return SQLITE_IOERR_FSYNC;
  if (plain) return main->pMethods->xSync(main, flags);
  MapBlocks blocks;
  bool removing = map.TakeChanges(&blocks);
  int rc = main->pMethods->xSync(main, flags);
  if (rc == SQLITE_OK && removing) rc = map.ShareRemoval();
  if (rc != SQLITE_OK) {
    map.KeepChanges(blocks);
    return rc;
  }
  if (blocks.empty()) return SQLITE_OK;
  rc = map.WriteChanges(blocks);
  return rc == SQLITE_OK ? map.Sync() : rc;
}

int StoredFile::ReadFile(sqlite3_file* file, void* buffer, int size, sqlite3_int64 offset) {
  int rc = file->pMethods->xRead(file, buffer, size, offset);
  if (rc == SQLITE_OK && offset < kFileStartBytes) {
    int overlaid = int(kFileStartBytes - offset);
    memcpy(buffer, map.FileStart() + offset, overlaid < size ? overlaid : size);
  }
  return rc;
}

int StoredFile::WriteFile(sqlite3_file* file, const void* buffer, int size, sqlite3_int64 offset) {
  if (offset != 0 || size < int(kFileStartBytes) || plain) return file->pMethods->xWrite(file, buffer, size, offset);
  int rc = map.SetFileStart(static_cast<const uint8_t*>(buffer));
  if (rc != SQLITE_OK) return rc;
  std::vector<uint8_t> copy(static_cast<const uint8_t*>(buffer), static_cast<const uint8_t*>(buffer) + size);
  memcpy(copy.data(), kStoredFileMagic, kFileStartBytes);
  return file->pMethods->xWrite(file, copy.data(), size, offset);
}

int StoredFile::Read(StoredConnection* connection, void* buffer, int size, sqlite3_int64 offset) {
  uint32_t page_size = map.PageSize();
  if (page_size == 0 || size <= 0) return ReadFile(connection->real, buffer, size, offset);
  uint32_t first = uint32_t(offset / page_size) + 1;
  uint32_t last = uint32_t((offset + size - 1) / page_size) + 1;
  for (;;) {
    uint64_t before = map.Removals();
    std::vector<uint32_t> absent;
    for (uint32_t page = first; page <= last; page++) {
      if (!IsPresent(map.Get(page)) && !Rescue(page)) absent.push_back(page);
    }
    if (!absent.empty()) {
      int rc = Await(connection, absent, [this](uint32_t page) { return IsPresent(map.Get(page)); });
      if (rc != SQLITE_OK) return rc;
      continue;
    }
    int rc = ReadFile(connection->real, buffer, size, offset);
    if (map.Removals() != before) continue;
    if (rc == SQLITE_OK) {
      for (uint32_t page = first; page <= last; page++) map.Touch(page);
    }
    return rc;
  }
}

bool StoredFile::ReadIfPresent(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size) {
  if (page > map.PageCount() || uint32_t(size) != map.PageSize()) return false;
  uint64_t before = map.Removals();
  if (!IsPresent(map.Get(page))) return false;
  if (ReadFile(file, buffer, size, sqlite3_int64(page - 1) * size) != SQLITE_OK) return false;
  return map.Removals() == before;
}

int StoredFile::Write(StoredConnection* connection, const void* buffer, int size, sqlite3_int64 offset) {
  if (size <= 0) return SQLITE_OK;
  int rc = AwaitRoom(connection);
  if (rc != SQLITE_OK) return rc;
  std::unique_lock<std::mutex> lock(content_mutex);
  if (!opened) return SQLITE_IOERR_WRITE;
  rc = MarkUnclean();
  if (rc != SQLITE_OK) return rc;
  if (map.PageCount() == 0 && offset == 0) map.SetPageSize(uint32_t(size));
  uint32_t page_size = map.PageSize();
  uint32_t first = uint32_t(offset / page_size) + 1;
  uint32_t last = uint32_t((offset + size - 1) / page_size) + 1;
  bool whole = offset % page_size == 0 && size % page_size == 0;
  std::vector<uint32_t> awaited;
  for (uint32_t page = first; page <= last; page++) {
    if (IsPresent(map.Get(page))) continue;
    if (!whole) return SQLITE_IOERR_WRITE;
    awaited.push_back(page);
  }
  rc = WriteFile(connection->real, buffer, size, offset);
  if (rc != SQLITE_OK) return rc;
  rc = map.NoteWritten(first, last);
  if (rc != SQLITE_OK) return rc;
  NoteGaps(first, last);
  lock.unlock();
  if (!awaited.empty()) Arrived(awaited.data(), awaited.size());
  return SQLITE_OK;
}

int StoredFile::Truncate(StoredConnection* connection, sqlite3_int64 size) {
  std::lock_guard<std::mutex> lock(content_mutex);
  if (!opened) return SQLITE_IOERR_TRUNCATE;
  int rc = MarkUnclean();
  uint32_t page_size = map.PageSize();
  if (rc == SQLITE_OK) rc = connection->real->pMethods->xTruncate(connection->real, size);
  if (rc != SQLITE_OK || page_size == 0) return rc;
  return map.Resize(uint32_t((size + page_size - 1) / page_size), kPending);
}

int StoredFile::LockLog(StoredConnection* connection, int offset, int count, int flags) {
  sqlite3_file* real = connection->real;
  if (offset != kCheckpointLock || count != 1 || !(flags & SQLITE_SHM_EXCLUSIVE)) {
    return real->pMethods->xShmLock(real, offset, count, flags);
  }
  std::lock_guard<std::mutex> lock(log_mutex);
  bool acquiring = (flags & SQLITE_SHM_LOCK) != 0;
  if (acquiring && checkpoints_held) return SQLITE_BUSY;
  int rc = real->pMethods->xShmLock(real, offset, count, flags);
  if (rc == SQLITE_OK) checkpointing = acquiring;
  return rc;
}

void StoredFile::ShareLog(StoredConnection* connection, volatile void* region) {
  std::lock_guard<std::mutex> lock(log_mutex);
  if (region) log_index = static_cast<const volatile uint8_t*>(region);
  if (!connection->shares_log) log_shares++;
  connection->shares_log = true;
}

void StoredFile::LeaveLog(StoredConnection* connection) {
  std::lock_guard<std::mutex> lock(log_mutex);
  if (!connection->shares_log) return;
  connection->shares_log = false;
  if (--log_shares == 0) log_index = nullptr;
}

bool StoredFile::HoldCheckpoints() {
  std::lock_guard<std::mutex> lock(log_mutex);
  if (checkpointing) return false;
  checkpoints_held = true;
  return true;
}

void StoredFile::ReleaseCheckpoints() {
  std::lock_guard<std::mutex> lock(log_mutex);
  checkpoints_held = false;
}

StoredFileStatus StoredFile::Status() {
  StoredFileStatus status;
  status.counts = map.Counts();
  status.page_size = map.PageSize();
  status.log_frames = 0;
  status.log_frames_copied = 0;
  std::lock_guard<std::mutex> lock(log_mutex);
  if (log_index) {
    status.log_frames = *reinterpret_cast<const volatile uint32_t*>(log_index + kLogFramesOffset);
    status.log_frames_copied = *reinterpret_cast<const volatile uint32_t*>(log_index + kLogBackfillOffset);
  }
  return status;
}

int StoredFile::BindCodec(sqlite3* db) {
  void* clone = nullptr;
  int rc = sirannon_store_codec_clone(db, &clone);
  if (rc != SQLITE_OK) return rc;
  std::lock_guard<std::mutex> lock(codec_mutex);
  sirannon_store_codec_free(codec);
  codec = clone;
  return SQLITE_OK;
}

}  // namespace sirannon
