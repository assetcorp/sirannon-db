namespace sirannon {

SharedPageMap::~SharedPageMap() {
  if (file && file->pMethods) file->pMethods->xClose(file);
  sqlite3_free(file);
  if (name) sqlite3_free_filename(name);
}

int SharedPageMap::Open(const std::string& path) {
  name = sqlite3_create_filename(path.c_str(), "", "", 0, nullptr);
  file = static_cast<sqlite3_file*>(sqlite3_malloc(vfs->szOsFile));
  if (!name || !file) return SQLITE_NOMEM;
  memset(file, 0, vfs->szOsFile);
  int opened = 0;
  int rc = vfs->xOpen(vfs, name, file, SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB, &opened);
  return rc == SQLITE_OK ? Refresh(&latest) : rc;
}

int SharedPageMap::Refresh(MapHeader* header) {
  MapHeader found;
  int rc = ReadMapHeader(file, &found);
  if (rc != SQLITE_OK) return rc;
  std::lock_guard<std::mutex> lock(mutex);
  if (found.removals > latest.removals) blocks.clear();
  if (found.removals >= latest.removals) latest = found;
  *header = found;
  return SQLITE_OK;
}

MapHeader SharedPageMap::Latest() {
  std::lock_guard<std::mutex> lock(mutex);
  return latest;
}

int SharedPageMap::IsOnDisk(uint32_t page, uint64_t removals, bool* present) {
  uint32_t block = (page - 1) / kMapBlockPages;
  uint32_t at = (page - 1) % kMapBlockPages;
  std::lock_guard<std::mutex> lock(mutex);
  bool is_latest = latest.removals == removals;
  if (is_latest) {
    auto known = blocks.find(block);
    if (known != blocks.end() && IsPresent(known->second[at])) {
      *present = true;
      return SQLITE_OK;
    }
  }
  std::vector<uint8_t> values(kMapBlockPages, kUnrecorded);
  int rc = file->pMethods->xRead(file, values.data(), int(values.size()),
                                 sqlite3_int64(kMapHeaderBytes) + sqlite3_int64(block) * kMapBlockPages);
  if (rc != SQLITE_OK && rc != SQLITE_IOERR_SHORT_READ) return rc;
  *present = IsPresent(values[at]);
  if (is_latest) blocks[block] = std::move(values);
  return SQLITE_OK;
}

static int HasMoved(sqlite3_file* file, bool* moved) {
  int value = 0;
  int rc = file->pMethods->xFileControl(file, SQLITE_FCNTL_HAS_MOVED, &value);
  *moved = rc == SQLITE_OK && value != 0;
  return rc == SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

int ReadOnlyFile::Open(OpenMode, uint32_t, uint32_t) {
  owner = std::this_thread::get_id();
  int rc = pages.Open(path + "-pages");
  if (rc == SQLITE_OK && IsReplaced()) rc = kFilesReplaced;
  return rc;
}

bool ReadOnlyFile::IsReplaced() {
  MapHeader header;
  return pages.Refresh(&header) != SQLITE_OK || header.replaced;
}

int ReadOnlyFile::Admit(sqlite3_file* file) {
  bool moved = false;
  int rc = HasMoved(file, &moved);
  if (rc != SQLITE_OK) return rc;
  return moved || IsReplaced() ? kFilesReplaced : SQLITE_OK;
}

int ReadOnlyFile::ReadRemovals(uint64_t* removals) {
  MapHeader header;
  int rc = pages.Refresh(&header);
  if (rc != SQLITE_OK) return rc;
  *removals = header.removals;
  return header.replaced ? kFilesReplaced : SQLITE_OK;
}

StoredFileStatus ReadOnlyFile::Status() {
  StoredFileStatus status = {};
  status.page_size = pages.Latest().page_size;
  status.counts.stored = fetched.Count();
  status.counts.cached = status.counts.stored;
  return status;
}

int ReadOnlyFile::LockLog(StoredConnection* connection, int offset, int count, int flags) {
  sqlite3_file* real = connection->real;
  const int shared = SQLITE_SHM_LOCK | SQLITE_SHM_SHARED;
  int rc = real->pMethods->xShmLock(real, offset, count, flags);
  if (rc != SQLITE_OK || (flags & shared) != shared || !IsReplaced()) return rc;
  real->pMethods->xShmLock(real, offset, count, SQLITE_SHM_UNLOCK | SQLITE_SHM_SHARED);
  return kFilesReplaced;
}

int ReadOnlyFile::ReadFromDisk(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size, int within,
                               MapHeader header, bool* read) {
  for (;;) {
    *read = false;
    bool present = false;
    int rc = pages.IsOnDisk(page, header.removals, &present);
    if (rc != SQLITE_OK || !present) return rc;
    sqlite3_int64 offset = sqlite3_int64(page - 1) * header.page_size + within;
    int result = file->pMethods->xRead(file, buffer, size, offset);
    MapHeader after;
    rc = pages.Refresh(&after);
    if (rc != SQLITE_OK) return rc;
    if (after.removals != header.removals) {
      header = after;
      continue;
    }
    if (result == SQLITE_OK && offset < sqlite3_int64(kFileStartBytes)) {
      int overlaid = int(kFileStartBytes) - int(offset);
      memcpy(buffer, after.file_start + offset, overlaid < size ? overlaid : size);
    }
    *read = true;
    return result;
  }
}

int ReadOnlyFile::ReadPage(StoredConnection* connection, uint32_t page, uint8_t* buffer, int size, int within) {
  bool read = false;
  int rc = ReadFromDisk(connection->real, page, buffer, size, within, pages.Latest(), &read);
  if (rc != SQLITE_OK || read) return rc;
  MapHeader absent;
  rc = pages.Refresh(&absent);
  if (rc != SQLITE_OK) return rc;
  auto is_present = [this, &absent](uint32_t wanted) {
    bool on_disk = false;
    return fetched.Holds(wanted, absent.removals) ||
           (pages.IsOnDisk(wanted, pages.Latest().removals, &on_disk) == SQLITE_OK && on_disk);
  };
  for (;;) {
    rc = fetched.Read(page, absent.removals, buffer, size, within, &read);
    if (rc != SQLITE_OK || read) return rc;
    rc = ReadFromDisk(connection->real, page, buffer, size, within, pages.Latest(), &read);
    if (rc != SQLITE_OK || read) return rc;
    rc = Await(connection, {page}, is_present);
    if (rc != SQLITE_OK) return rc;
  }
}

int ReadOnlyFile::Read(StoredConnection* connection, void* buffer, int size, sqlite3_int64 offset) {
  if (size <= 0) return SQLITE_OK;
  MapHeader header = pages.Latest();
  if (header.page_size == 0) {
    int result = connection->real->pMethods->xRead(connection->real, buffer, size, offset);
    int rc = pages.Refresh(&header);
    if (rc != SQLITE_OK || header.page_size == 0) return rc == SQLITE_OK ? result : rc;
  }
  uint8_t* target = static_cast<uint8_t*>(buffer);
  while (size > 0) {
    int within = int(offset % header.page_size);
    int left = int(header.page_size) - within;
    int length = left < size ? left : size;
    int rc = ReadPage(connection, uint32_t(offset / header.page_size) + 1, target, length, within);
    if (rc == SQLITE_IOERR_SHORT_READ) memset(target + length, 0, size_t(size - length));
    if (rc != SQLITE_OK) return rc;
    target += length;
    offset += length;
    size -= length;
  }
  return SQLITE_OK;
}

bool ReadOnlyFile::ReadIfPresent(sqlite3_file* file, uint32_t page, uint8_t* buffer, int size) {
  MapHeader header = pages.Latest();
  if (uint32_t(size) != header.page_size) return false;
  bool read = false;
  int rc = ReadFromDisk(file, page, buffer, size, 0, header, &read);
  if (rc != SQLITE_OK || read) return rc == SQLITE_OK;
  if (pages.Refresh(&header) != SQLITE_OK) return false;
  return fetched.Read(page, header.removals, buffer, size, 0, &read) == SQLITE_OK && read;
}

int ReadOnlyFile::Install(const uint32_t* numbers, size_t count, const uint8_t* data, const uint8_t* digests, bool,
                          uint64_t removals, uint8_t* failed) {
  uint32_t page_size = pages.Latest().page_size;
  for (size_t i = 0; i < count; i++) {
    uint8_t digest[SIRANNON_DIGEST_BYTES];
    const uint8_t* image = data + i * page_size;
    const uint8_t* expected = digests + i * SIRANNON_DIGEST_BYTES;
    sirannon_store_digest(numbers[i], image, int(page_size), digest);
    failed[i] = memcmp(digest, expected, SIRANNON_DIGEST_BYTES) != 0;
    if (failed[i]) continue;
    int rc = fetched.Add(numbers[i], removals, image, page_size, expected);
    if (rc != SQLITE_OK) return rc;
  }
  Arrived(numbers, count);
  return SQLITE_OK;
}

void ReadOnlyFile::KeepUnchanged(const uint32_t* numbers, size_t count, const uint8_t* digests, uint64_t removals,
                                 uint8_t* kept) {
  std::vector<uint32_t> arrived;
  for (size_t i = 0; i < count; i++) {
    kept[i] = fetched.Keep(numbers[i], removals, digests + i * SIRANNON_DIGEST_BYTES);
    if (kept[i]) arrived.push_back(numbers[i]);
  }
  if (!arrived.empty()) Arrived(arrived.data(), arrived.size());
}

}  // namespace sirannon
