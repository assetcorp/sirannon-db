namespace sirannon {

static const uint8_t kMapMagic[8] = {'S', 'I', 'R', 'M', 'A', 'P', '0', '1'};
static const uint32_t kMapVersion = 1;
static const uint32_t kLoadPages = 1u << 20;

static void PutInteger(uint8_t* out, uint32_t value) {
  out[0] = value >> 24;
  out[1] = value >> 16;
  out[2] = value >> 8;
  out[3] = value;
}

static uint32_t GetInteger(const uint8_t* in) {
  return (uint32_t(in[0]) << 24) | (uint32_t(in[1]) << 16) | (uint32_t(in[2]) << 8) | in[3];
}

static uint8_t RecordedValue(uint8_t value) {
  uint8_t kept = value & (kInterior | kBacklog);
  switch (value & kStateMask) {
    case kAbsent:
    case kRemoving:
      return kAbsent | (value & kInterior);
    case kStored:
      return kStored | (value & (kInterior | kUnverified));
    default:
      return kPending | kept;
  }
}

PageMap::~PageMap() {
  Close();
  for (uint32_t i = 0; i < kChunks; i++) {
    free(chunks[i].load());
    free(changed[i]);
  }
}

int PageMap::CreateDurably() {
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_SUPER_JOURNAL;
  int opened = 0;
  int rc = vfs->xOpen(vfs, name, file, flags, &opened);
  if (rc == SQLITE_OK) rc = Sync();
  if (file->pMethods) file->pMethods->xClose(file);
  memset(file, 0, vfs->szOsFile);
  return rc;
}

int PageMap::Open(const std::string& path, bool create) {
  name = sqlite3_create_filename(path.c_str(), "", "", 0, nullptr);
  file = static_cast<sqlite3_file*>(sqlite3_malloc(vfs->szOsFile));
  if (!name || !file) return SQLITE_NOMEM;
  memset(file, 0, vfs->szOsFile);
  int rc = create ? CreateDurably() : SQLITE_OK;
  if (rc != SQLITE_OK) return rc;
  int opened = 0;
  rc = vfs->xOpen(vfs, name, file, SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB, &opened);
  if (rc == SQLITE_OK && (opened & SQLITE_OPEN_READONLY)) rc = SQLITE_READONLY;
  if (rc == SQLITE_OK) rc = file->pMethods->xLock(file, SQLITE_LOCK_SHARED);
  if (rc == SQLITE_OK) rc = file->pMethods->xLock(file, SQLITE_LOCK_EXCLUSIVE);
  if (rc == SQLITE_OK && create) rc = file->pMethods->xTruncate(file, 0);
  return rc;
}

int PageMap::Close() {
  int rc = SQLITE_OK;
  if (file && file->pMethods) rc = file->pMethods->xClose(file);
  sqlite3_free(file);
  file = nullptr;
  if (name) sqlite3_free_filename(name);
  name = nullptr;
  return rc;
}

int PageMap::Delete() {
  if (!name) return SQLITE_MISUSE;
  std::string path = name;
  Close();
  return vfs->xDelete(vfs, path.c_str(), 1);
}

PageMap::Place PageMap::PlaceOf(uint32_t index) {
  uint32_t chunk = uint32_t(std::bit_width(index / kMapBlockPages + 1)) - 1;
  return {chunk, index - ChunkStart(chunk)};
}

std::atomic<uint8_t>* PageMap::Slot(uint32_t page) const {
  Place place = PlaceOf(page - 1);
  std::atomic<uint8_t>* chunk = chunks[place.chunk].load(std::memory_order_acquire);
  return chunk ? chunk + place.offset : nullptr;
}

std::atomic<uint8_t>& PageMap::ChangedBlock(uint32_t index) const {
  Place place = PlaceOf(index);
  return changed[place.chunk][place.offset / kMapBlockPages];
}

int PageMap::EnsureChunks(uint32_t pages) {
  for (uint32_t i = 0; i < kChunks && ChunkStart(i) < pages; i++) {
    if (chunks[i].load(std::memory_order_acquire)) continue;
    free(changed[i]);
    changed[i] = static_cast<std::atomic<uint8_t>*>(calloc(size_t(1) << i, 1));
    void* chunk = calloc(size_t(kMapBlockPages) << i, 1);
    if (!changed[i] || !chunk) {
      free(chunk);
      return SQLITE_NOMEM;
    }
    chunks[i].store(static_cast<std::atomic<uint8_t>*>(chunk), std::memory_order_release);
  }
  return SQLITE_OK;
}

void PageMap::Count(uint8_t before, uint8_t after) {
  counts[before & kStateMask].fetch_sub(1, std::memory_order_relaxed);
  counts[after & kStateMask].fetch_add(1, std::memory_order_relaxed);
  bool was = IsPending(before) && (before & kBacklog);
  bool is = IsPending(after) && (after & kBacklog);
  if (was != is) backlog.fetch_add(is ? 1 : -1, std::memory_order_relaxed);
}

void PageMap::MarkChanged(uint32_t page) {
  ChangedBlock(page - 1).store(1, std::memory_order_release);
}

uint8_t PageMap::Get(uint32_t page) const {
  if (page == 0 || page > PageCount()) return kUnrecorded;
  return Slot(page)->load(std::memory_order_seq_cst);
}

void PageMap::Set(uint32_t page, uint8_t value) {
  uint8_t before = Slot(page)->exchange(value, std::memory_order_seq_cst);
  Count(before, value);
  if (RecordedValue(before) != RecordedValue(value)) MarkChanged(page);
}

bool PageMap::Change(uint32_t page, uint8_t expected, uint8_t value) {
  if (page == 0 || page > PageCount()) return false;
  if (!Slot(page)->compare_exchange_strong(expected, value, std::memory_order_seq_cst)) return false;
  Count(expected, value);
  if (RecordedValue(expected) != RecordedValue(value)) MarkChanged(page);
  return true;
}

void PageMap::Touch(uint32_t page) {
  if (page == 0 || page > PageCount()) return;
  std::atomic<uint8_t>* slot = Slot(page);
  uint8_t value = slot->load(std::memory_order_relaxed);
  if (value & kUntouched) slot->fetch_and(uint8_t(~kUntouched), std::memory_order_relaxed);
  else if (!(value & kReferenced)) slot->fetch_or(kReferenced, std::memory_order_relaxed);
}

int PageMap::CanFreeSpace() {
  const std::vector<uint8_t> block(kMapHeaderBytes, 1);
  int rc = file->pMethods->xWrite(file, block.data(), int(block.size()), 0);
  if (rc == SQLITE_OK) rc = sirannon_store_free_space(file, 0, kMapHeaderBytes);
  if (rc != SQLITE_OK) return rc;
  return file->pMethods->xTruncate(file, 0);
}

int PageMap::Resize(uint32_t pages, uint8_t value) {
  if (pages > kMaxPages) return SQLITE_FULL;
  int rc = EnsureChunks(pages);
  if (rc != SQLITE_OK) return rc;
  uint32_t current = PageCount();
  if (pages < current) {
    page_count.store(pages, std::memory_order_release);
    for (uint32_t page = pages + 1; page <= current; page++) {
      uint8_t before = Slot(page)->exchange(kUnrecorded, std::memory_order_seq_cst);
      counts[before & kStateMask].fetch_sub(1, std::memory_order_relaxed);
      if (IsPending(before) && (before & kBacklog)) backlog.fetch_sub(1, std::memory_order_relaxed);
      MarkChanged(page);
    }
    return SQLITE_OK;
  }
  for (uint32_t page = current + 1; page <= pages; page++) {
    uint8_t stored = page == LockPage() ? uint8_t(kStored) : value;
    Slot(page)->store(stored, std::memory_order_seq_cst);
    counts[stored & kStateMask].fetch_add(1, std::memory_order_relaxed);
    if (IsPending(stored) && (stored & kBacklog)) backlog.fetch_add(1, std::memory_order_relaxed);
    MarkChanged(page);
  }
  page_count.store(pages, std::memory_order_release);
  return SQLITE_OK;
}

int PageMap::Load(uint32_t pages) {
  uint8_t header[64];
  int rc = file->pMethods->xRead(file, header, sizeof(header), 0);
  if (rc == SQLITE_IOERR_SHORT_READ || (rc == SQLITE_OK && (memcmp(header, kMapMagic, sizeof(kMapMagic)) != 0 ||
                                                            GetInteger(header + 8) != kMapVersion))) {
    return SQLITE_CORRUPT;
  }
  if (rc != SQLITE_OK) return rc;
  SetPageSize(GetInteger(header + 12));
  memcpy(file_start, header + 16, kFileStartBytes);
  loaded_clean = header[32] == 1;
  rc = Resize(pages, kUnrecorded);
  if (rc != SQLITE_OK) return rc;
  sqlite3_int64 size = 0;
  rc = file->pMethods->xFileSize(file, &size);
  if (rc != SQLITE_OK) return rc;
  sqlite3_int64 held = size > kMapHeaderBytes ? size - kMapHeaderBytes : 0;
  uint32_t recorded = held < pages ? uint32_t(held) : pages;
  std::vector<uint8_t> values(kLoadPages < recorded ? kLoadPages : recorded);
  for (uint32_t length = 0, start = 0; start < recorded; start += length) {
    length = recorded - start < kLoadPages ? recorded - start : kLoadPages;
    rc = file->pMethods->xRead(file, values.data(), int(length), sqlite3_int64(kMapHeaderBytes) + start);
    if (rc != SQLITE_OK) return rc;
    for (uint32_t i = 0; i < length; i++) {
      uint8_t value = values[i];
      uint8_t state = value & kStateMask;
      if (state > kPending) return SQLITE_CORRUPT;
      if (state == kStored && !loaded_clean && start + i + 1 != LockPage()) value |= kUnverified;
      Count(Slot(start + i + 1)->exchange(value, std::memory_order_seq_cst), value);
    }
  }
  return SQLITE_OK;
}

int PageMap::SetFileStart(const uint8_t* bytes) {
  if (memcmp(file_start, bytes, kFileStartBytes) == 0) return SQLITE_OK;
  memcpy(file_start, bytes, kFileStartBytes);
  return WriteHeader(false);
}

PageCounts PageMap::Counts() const {
  PageCounts result;
  result.pages = PageCount();
  result.stored = counts[kStored].load(std::memory_order_relaxed);
  result.pending = counts[kPending].load(std::memory_order_relaxed) + counts[kUploading].load(std::memory_order_relaxed) +
                   counts[kUnrecorded].load(std::memory_order_relaxed);
  result.backlog = backlog.load(std::memory_order_relaxed);
  return result;
}

void PageMap::TakeChanges(MapBlocks* blocks) {
  uint32_t pages = PageCount();
  for (uint32_t start = 0; start < pages; start += kMapBlockPages) {
    if (ChangedBlock(start).exchange(0, std::memory_order_seq_cst) == 0) continue;
    uint32_t length = pages - start < kMapBlockPages ? pages - start : kMapBlockPages;
    std::vector<uint8_t> values(length);
    for (uint32_t i = 0; i < length; i++) values[i] = RecordedValue(Get(start + i + 1));
    blocks->emplace_back(start, std::move(values));
  }
}

void PageMap::KeepChanges(const MapBlocks& blocks) {
  for (const auto& block : blocks) MarkChanged(block.first + 1);
}

int PageMap::WriteChanges(const MapBlocks& blocks) {
  for (const auto& [start, values] : blocks) {
    int rc = file->pMethods->xWrite(file, values.data(), int(values.size()), sqlite3_int64(kMapHeaderBytes) + start);
    if (rc != SQLITE_OK) {
      KeepChanges(blocks);
      return rc;
    }
  }
  return SQLITE_OK;
}

int PageMap::WriteHeader(bool clean) {
  uint8_t header[64] = {0};
  memcpy(header, kMapMagic, sizeof(kMapMagic));
  PutInteger(header + 8, kMapVersion);
  PutInteger(header + 12, PageSize());
  memcpy(header + 16, file_start, kFileStartBytes);
  header[32] = clean ? 1 : 0;
  return file->pMethods->xWrite(file, header, sizeof(header), 0);
}

int PageMap::Sync() {
  return file->pMethods->xSync(file, SQLITE_SYNC_NORMAL | SQLITE_SYNC_DATAONLY);
}

}  // namespace sirannon
