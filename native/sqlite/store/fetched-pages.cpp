namespace sirannon {

static const size_t kFewestSlots = 1024;

FetchedPages::~FetchedPages() { Clear(); }

int FetchedPages::Open() {
  uint64_t suffix = 0;
  sqlite3_randomness(sizeof(suffix), &suffix);
  std::string unique = path + "-reads-" + std::to_string(suffix);
  name = sqlite3_create_filename(unique.c_str(), "", "", 0, nullptr);
  file = static_cast<sqlite3_file*>(sqlite3_malloc(vfs->szOsFile));
  if (!name || !file) return SQLITE_NOMEM;
  memset(file, 0, vfs->szOsFile);
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXCLUSIVE | SQLITE_OPEN_DELETEONCLOSE |
              SQLITE_OPEN_TEMP_DB;
  int opened = 0;
  return vfs->xOpen(vfs, name, file, flags, &opened);
}

void FetchedPages::Clear() {
  if (file && file->pMethods) file->pMethods->xClose(file);
  sqlite3_free(file);
  file = nullptr;
  if (name) sqlite3_free_filename(name);
  name = nullptr;
  slots.clear();
  places.clear();
  next = 0;
}

size_t FetchedPages::MostSlots() const {
  size_t limit = slot_bytes == 0 ? 0 : size_t(most_bytes / slot_bytes);
  return limit < kFewestSlots ? kFewestSlots : limit;
}

void FetchedPages::Limit(int64_t bytes) {
  std::lock_guard<std::mutex> lock(mutex);
  most_bytes = bytes;
  if (slots.size() > MostSlots() || bytes == 0) Clear();
}

int64_t FetchedPages::Count() {
  std::lock_guard<std::mutex> lock(mutex);
  return int64_t(slots.size());
}

bool FetchedPages::Holds(uint32_t page, uint64_t removals) {
  std::lock_guard<std::mutex> lock(mutex);
  auto place = places.find(page);
  return place != places.end() && slots[place->second].removals >= removals;
}

int FetchedPages::Read(uint32_t page, uint64_t removals, uint8_t* buffer, int size, int offset, bool* found) {
  std::lock_guard<std::mutex> lock(mutex);
  auto place = places.find(page);
  *found = place != places.end() && slots[place->second].removals >= removals;
  if (!*found) return SQLITE_OK;
  slots[place->second].referenced = true;
  return file->pMethods->xRead(file, buffer, size, sqlite3_int64(place->second) * slot_bytes + offset);
}

bool FetchedPages::Keep(uint32_t page, uint64_t removals, const uint8_t* digest) {
  std::lock_guard<std::mutex> lock(mutex);
  auto place = places.find(page);
  if (place == places.end()) return false;
  Slot& slot = slots[place->second];
  if (memcmp(slot.digest, digest, SIRANNON_DIGEST_BYTES) != 0) return false;
  if (slot.removals < removals) slot.removals = removals;
  return true;
}

uint32_t FetchedPages::TakeSlot(uint32_t page) {
  auto place = places.find(page);
  if (place != places.end()) return place->second;
  if (slots.size() < MostSlots()) {
    slots.emplace_back();
    return uint32_t(slots.size() - 1);
  }
  while (slots[next].referenced) {
    slots[next].referenced = false;
    next = uint32_t((next + 1) % slots.size());
  }
  uint32_t taken = next;
  next = uint32_t((next + 1) % slots.size());
  places.erase(slots[taken].page);
  return taken;
}

int FetchedPages::Add(uint32_t page, uint64_t removals, const uint8_t* data, uint32_t page_size,
                      const uint8_t* digest) {
  std::lock_guard<std::mutex> lock(mutex);
  if (slot_bytes != page_size) {
    Clear();
    slot_bytes = page_size;
  }
  if (!file) {
    int rc = Open();
    if (rc != SQLITE_OK) {
      Clear();
      return rc;
    }
  }
  uint32_t taken = TakeSlot(page);
  Slot& slot = slots[taken];
  if (slot.page == page && slot.removals > removals) return SQLITE_OK;
  places.erase(page);
  slot.page = 0;
  int rc = file->pMethods->xWrite(file, data, int(page_size), sqlite3_int64(taken) * page_size);
  if (rc != SQLITE_OK) return rc;
  slot.page = page;
  slot.removals = removals;
  slot.referenced = false;
  memcpy(slot.digest, digest, SIRANNON_DIGEST_BYTES);
  places[page] = taken;
  return SQLITE_OK;
}

}  // namespace sirannon
