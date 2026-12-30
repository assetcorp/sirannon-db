namespace sirannon {

static const uint8_t kMapMagic[8] = {'S', 'I', 'R', 'M', 'A', 'P', '0', '1'};
static const uint32_t kMapVersion = 1;
static const uint32_t kLoadPages = 1u << 20;
static const uint32_t kHeaderFieldBytes = 64;
static const uint32_t kCleanOffset = 32;
static const uint32_t kReplacedOffset = 33;
static const uint32_t kRemovalsOffset = 40;
static const uint32_t kRemovalsPerMillisecondBits = 20;

static void PutInteger(uint8_t* out, uint32_t value) {
  out[0] = value >> 24;
  out[1] = value >> 16;
  out[2] = value >> 8;
  out[3] = value;
}

static uint32_t GetInteger(const uint8_t* in) {
  return (uint32_t(in[0]) << 24) | (uint32_t(in[1]) << 16) | (uint32_t(in[2]) << 8) | in[3];
}

int ReadMapHeader(sqlite3_file* file, MapHeader* header) {
  uint8_t bytes[kHeaderFieldBytes];
  int rc = file->pMethods->xRead(file, bytes, sizeof(bytes), 0);
  if (rc == SQLITE_IOERR_SHORT_READ) return SQLITE_CORRUPT;
  if (rc != SQLITE_OK) return rc;
  if (memcmp(bytes, kMapMagic, sizeof(kMapMagic)) != 0 || GetInteger(bytes + 8) != kMapVersion) return SQLITE_CORRUPT;
  header->page_size = GetInteger(bytes + 12);
  memcpy(header->file_start, bytes + 16, kFileStartBytes);
  header->clean = bytes[kCleanOffset] == 1;
  header->replaced = bytes[kReplacedOffset] == 1;
  header->removals = (uint64_t(GetInteger(bytes + kRemovalsOffset)) << 32) | GetInteger(bytes + kRemovalsOffset + 4);
  return SQLITE_OK;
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
    free(unit_pages[i]);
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
  if (rc == SQLITE_OK && create) {
    auto now = std::chrono::system_clock::now().time_since_epoch();
    uint64_t milliseconds = uint64_t(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
    removals.store(milliseconds << kRemovalsPerMillisecondBits, std::memory_order_seq_cst);
    rc = file->pMethods->xTruncate(file, 0);
  }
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
    bool counts_units = FreeUnitPages() > 1;
    free(unit_pages[i]);
    unit_pages[i] = counts_units ? static_cast<std::atomic<uint8_t>*>(calloc((size_t(kMapBlockPages) << i) / 2, 1))
                                 : nullptr;
    if (!changed[i] || !chunk || (counts_units && !unit_pages[i])) {
      free(chunk);
      return SQLITE_NOMEM;
    }
    chunks[i].store(static_cast<std::atomic<uint8_t>*>(chunk), std::memory_order_release);
  }
  return SQLITE_OK;
}

void PageMap::Count(uint32_t page, uint8_t before, uint8_t after) {
  counts[before & kStateMask].fetch_sub(1, std::memory_order_relaxed);
  counts[after & kStateMask].fetch_add(1, std::memory_order_relaxed);
  bool was = IsPending(before) && (before & kBacklog);
  bool is = IsPending(after) && (after & kBacklog);
  if (was != is) backlog.fetch_add(is ? 1 : -1, std::memory_order_relaxed);
  if (IsPresent(before) != IsPresent(after)) CountUnit(page, IsPresent(after));
}

void PageMap::CountUnit(uint32_t page, bool arrives) {
  uint32_t unit = FreeUnitPages();
  Place place = PlaceOf(page - 1);
  if (unit == 1 || !unit_pages[place.chunk]) return;
  std::atomic<uint8_t>& held = unit_pages[place.chunk][place.offset / unit];
  if (arrives) {
    if (held.fetch_add(1, std::memory_order_relaxed) == 0) units.fetch_add(1, std::memory_order_relaxed);
  } else if (held.fetch_sub(1, std::memory_order_relaxed) == 1) {
    units.fetch_sub(1, std::memory_order_relaxed);
  }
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
  Count(page, before, value);
  if (RecordedValue(before) != RecordedValue(value)) MarkChanged(page);
}

bool PageMap::Change(uint32_t page, uint8_t expected, uint8_t value) {
  if (page == 0 || page > PageCount()) return false;
  if (!Slot(page)->compare_exchange_strong(expected, value, std::memory_order_seq_cst)) return false;
  Count(page, expected, value);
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
      if (IsPresent(before)) CountUnit(page, false);
      MarkChanged(page);
    }
    return SQLITE_OK;
  }
  for (uint32_t page = current + 1; page <= pages; page++) {
    uint8_t stored = page == LockPage() ? uint8_t(kStored) : value;
    Slot(page)->store(stored, std::memory_order_seq_cst);
    counts[stored & kStateMask].fetch_add(1, std::memory_order_relaxed);
    if (IsPending(stored) && (stored & kBacklog)) backlog.fetch_add(1, std::memory_order_relaxed);
    if (IsPresent(stored)) CountUnit(page, true);
    MarkChanged(page);
  }
  page_count.store(pages, std::memory_order_release);
  return SQLITE_OK;
}

int PageMap::Load(uint32_t pages) {
  MapHeader header;
  int rc = ReadMapHeader(file, &header);
  if (rc != SQLITE_OK) return rc;
  SetPageSize(header.page_size);
  memcpy(file_start, header.file_start, kFileStartBytes);
  loaded_clean = header.clean;
  removals.store(header.removals + 1, std::memory_order_seq_cst);
  if (header.replaced) rc = WriteHeader(header.clean);
  if (rc != SQLITE_OK) return rc;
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
      if (start + i + 1 == LockPage()) value = kStored;
      else if (state == kStored && !loaded_clean) value |= kUnverified;
      Count(start + i + 1, Slot(start + i + 1)->exchange(value, std::memory_order_seq_cst), value);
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
  int64_t on_disk = units.load(std::memory_order_relaxed) * FreeUnitPages() - result.pending;
  result.cached = on_disk > result.stored ? on_disk : result.stored;
  return result;
}

bool PageMap::TakeChanges(MapBlocks* blocks) {
  uint32_t pages = PageCount();
  bool removing = false;
  for (uint32_t start = 0; start < pages; start += kMapBlockPages) {
    if (ChangedBlock(start).exchange(0, std::memory_order_seq_cst) == 0) continue;
    uint32_t length = pages - start < kMapBlockPages ? pages - start : kMapBlockPages;
    std::vector<uint8_t> values(length);
    for (uint32_t i = 0; i < length; i++) {
      uint8_t value = Get(start + i + 1);
      removing = removing || (value & kStateMask) == kRemoving;
      values[i] = RecordedValue(value);
    }
    blocks->emplace_back(start, std::move(values));
  }
  return removing;
}

void PageMap::KeepChanges(const MapBlocks& blocks) {
  for (const auto& block : blocks) MarkChanged(block.first + 1);
}

int PageMap::WriteChanges(const MapBlocks& blocks) {
  for (const auto& [start, taken] : blocks) {
    std::vector<uint8_t> values = taken;
    std::lock_guard<std::mutex> lock(values_mutex);
    for (uint32_t i = 0; i < values.size(); i++) {
      if ((values[i] & kStateMask) == kAbsent && IsPending(Get(start + i + 1))) values[i] = kPending;
    }
    int rc = file->pMethods->xWrite(file, values.data(), int(values.size()), sqlite3_int64(kMapHeaderBytes) + start);
    if (rc != SQLITE_OK) {
      KeepChanges(blocks);
      return rc;
    }
  }
  return SQLITE_OK;
}

int PageMap::NoteWritten(uint32_t first, uint32_t last) {
  std::lock_guard<std::mutex> lock(values_mutex);
  uint32_t unrecorded = last > PageCount() ? PageCount() + 1 : last + 1;
  for (uint32_t page = first; page < unrecorded; page++) {
    uint8_t value = Get(page);
    bool recorded = IsPresent(value) && ((value & kStateMask) != kStored || !(value & kStoredSinceRecord));
    if (!recorded) unrecorded = page;
  }
  if (unrecorded <= last) {
    const std::vector<uint8_t> values(last - unrecorded + 1, kPending);
    int rc = file->pMethods->xWrite(file, values.data(), int(values.size()),
                                    sqlite3_int64(kMapHeaderBytes) + unrecorded - 1);
    if (rc != SQLITE_OK) return rc;
  }
  if (last > PageCount()) {
    int rc = Resize(last, kPending);
    if (rc != SQLITE_OK) return rc;
  }
  for (uint32_t page = first; page <= last; page++) Set(page, kPending | kReferenced);
  return SQLITE_OK;
}

int PageMap::ShareRemoval() {
  std::lock_guard<std::mutex> lock(header_mutex);
  uint8_t bytes[8];
  uint64_t value = removals.fetch_add(1, std::memory_order_seq_cst) + 1;
  PutInteger(bytes, uint32_t(value >> 32));
  PutInteger(bytes + 4, uint32_t(value));
  return file->pMethods->xWrite(file, bytes, sizeof(bytes), kRemovalsOffset);
}

int PageMap::WriteHeader(bool clean, bool replaced) {
  std::lock_guard<std::mutex> lock(header_mutex);
  uint8_t header[kHeaderFieldBytes] = {0};
  uint64_t removed = Removals();
  memcpy(header, kMapMagic, sizeof(kMapMagic));
  PutInteger(header + 8, kMapVersion);
  PutInteger(header + 12, PageSize());
  memcpy(header + 16, file_start, kFileStartBytes);
  header[kCleanOffset] = clean ? 1 : 0;
  header[kReplacedOffset] = replaced ? 1 : 0;
  PutInteger(header + kRemovalsOffset, uint32_t(removed >> 32));
  PutInteger(header + kRemovalsOffset + 4, uint32_t(removed));
  return file->pMethods->xWrite(file, header, sizeof(header), 0);
}

int PageMap::Sync() {
  return file->pMethods->xSync(file, SQLITE_SYNC_NORMAL | SQLITE_SYNC_DATAONLY);
}

}  // namespace sirannon
