namespace sirannon {

static const std::chrono::milliseconds kInterruptCheckInterval(25);
static const uint8_t kInteriorIndexPage = 2;
static const uint8_t kInteriorTablePage = 5;
static const uint32_t kFirstPageHeaderOffset = 100;
static const size_t kMostBytesPerWrite = 64 * 1024;

struct LocalReadContext {
  StoredFile* store;
  sqlite3_file* file;
};

static int ReadLocalPage(void* context, unsigned int page, unsigned char* buffer, int size) {
  LocalReadContext* local = static_cast<LocalReadContext*>(context);
  return local->store->ReadIfPresent(local->file, page, buffer, size) ? 1 : 0;
}

static bool WaitUnlessStopped(std::condition_variable& changed, std::unique_lock<std::mutex>& lock) {
  if (changed.wait_for(lock, kInterruptCheckInterval) == std::cv_status::no_timeout) return true;
  lock.unlock();
  bool runs = RunThreadInterrupts();
  lock.lock();
  return runs;
}

bool StoredFile::Rescue(uint32_t page) {
  uint8_t value = map.Get(page);
  while ((value & kStateMask) == kRemoving) {
    if (map.Change(page, value, uint8_t((value & ~kStateMask) | kStored | kReferenced | kStoredSinceRecord))) {
      return true;
    }
    value = map.Get(page);
  }
  return IsPresent(value);
}

int StoredFile::Await(StoredConnection* connection, const std::vector<uint32_t>& wanted,
                      const PresenceCheck& is_present) {
  if (connection->local_only) return kPageAbsentLocally;
  if (std::this_thread::get_id() == owner) return SQLITE_IOERR_BLOCKED;

  uint32_t ahead[SIRANNON_AHEAD_MAX_PAGES];
  int ahead_count = 0;
  if (wanted.size() == 1 && connection->db) {
    LocalReadContext local = {this, connection->real};
    ahead_count = sirannon_store_ahead(connection->db, wanted[0], connection->ahead, ReadLocalPage, &local, ahead);
  }

  std::unique_lock<std::mutex> lock(wait_mutex);
  for (uint32_t page : wanted) misses[page].waiters++;
  bool first_pass = true;
  int error = SQLITE_OK;
  for (;;) {
    std::vector<uint32_t> group;
    bool waiting = false;
    for (uint32_t page : wanted) {
      if (is_present(page)) continue;
      waiting = true;
      Miss& miss = misses[page];
      if (miss.error != SQLITE_OK) error = miss.error;
      if (miss.requested) continue;
      miss.requested = true;
      group.push_back(page);
    }
    if (!waiting || error != SQLITE_OK) break;
    if (closed) {
      error = IsReplaced() ? kFilesReplaced : kStoreUnavailable;
      break;
    }
    if (connection->db && sirannon_store_interrupted(connection->db)) {
      error = SQLITE_INTERRUPT;
      break;
    }
    uint32_t wanted_count = uint32_t(group.size());
    for (int i = 0; first_pass && i < ahead_count; i++) {
      if (misses.find(ahead[i]) == misses.end() && !is_present(ahead[i])) group.push_back(ahead[i]);
    }
    first_pass = false;
    if (!group.empty()) {
      bool idle = requests.empty();
      requests.push_back(wanted_count);
      requests.push_back(uint32_t(group.size()));
      requests.insert(requests.end(), group.begin(), group.end());
      if (idle && wake) wake();
    }
    if (!WaitUnlessStopped(arrived, lock)) {
      error = SQLITE_INTERRUPT;
      break;
    }
  }
  for (uint32_t page : wanted) {
    auto entry = misses.find(page);
    if (--entry->second.waiters == 0) misses.erase(entry);
  }
  return error;
}

void StoredFile::LimitPending(int64_t pages) {
  std::lock_guard<std::mutex> lock(wait_mutex);
  most_pending.store(pages, std::memory_order_relaxed);
  room.notify_all();
}

int StoredFile::AwaitRoom(StoredConnection* connection) {
  if (most_pending.load(std::memory_order_relaxed) == 0) return SQLITE_OK;
  std::unique_lock<std::mutex> lock(wait_mutex);
  for (;;) {
    int64_t limit = most_pending.load(std::memory_order_relaxed);
    if (limit == 0 || map.Counts().pending < limit) return SQLITE_OK;
    if (closed) return kStoreUnavailable;
    if (std::this_thread::get_id() == owner) return SQLITE_IOERR_BLOCKED;
    if (connection->db && sirannon_store_interrupted(connection->db)) return SQLITE_INTERRUPT;
    if (!WaitUnlessStopped(room, lock)) return SQLITE_INTERRUPT;
  }
}

std::vector<uint32_t> StoredFile::TakeRequests() {
  std::lock_guard<std::mutex> lock(wait_mutex);
  std::vector<uint32_t> taken;
  taken.swap(requests);
  return taken;
}

void StoredFile::Arrived(const uint32_t* pages, size_t count) {
  std::lock_guard<std::mutex> lock(wait_mutex);
  bool awaited = false;
  for (size_t i = 0; i < count; i++) {
    auto entry = misses.find(pages[i]);
    if (entry == misses.end()) continue;
    entry->second.requested = false;
    awaited = true;
  }
  if (awaited) arrived.notify_all();
}

void StoredFile::Fail(const uint32_t* pages, size_t count, int code) {
  std::lock_guard<std::mutex> lock(wait_mutex);
  for (size_t i = 0; i < count; i++) {
    auto entry = misses.find(pages[i]);
    if (entry != misses.end()) entry->second.error = code;
  }
  arrived.notify_all();
}

bool StoredFile::Awaited(uint32_t page) {
  std::lock_guard<std::mutex> lock(wait_mutex);
  return misses.find(page) != misses.end();
}

int StoredFile::Install(const uint32_t* pages, size_t count, const uint8_t* data, const uint8_t* digests,
                        bool all_interior, uint64_t, uint8_t* failed) {
  uint32_t page_size = map.PageSize();
  std::vector<uint8_t> scratch;
  std::vector<uint8_t> interior(count);
  for (size_t i = 0; i < count; i++) {
    uint8_t digest[SIRANNON_DIGEST_BYTES];
    const uint8_t* image = data + i * page_size;
    sirannon_store_digest(pages[i], image, int(page_size), digest);
    failed[i] = memcmp(digest, digests + i * SIRANNON_DIGEST_BYTES, SIRANNON_DIGEST_BYTES) != 0;
    interior[i] = all_interior || (!failed[i] && IsInteriorPage(pages[i], image, &scratch));
  }
  int rc = SQLITE_OK;
  {
    std::lock_guard<std::mutex> lock(content_mutex);
    rc = MarkUnclean();
    for (size_t i = 0; i < count && rc == SQLITE_OK;) {
      size_t run = 0;
      while (i + run < count && (run + 1) * page_size <= kMostBytesPerWrite && !failed[i + run] &&
             pages[i + run] == pages[i] + run && (map.Get(pages[i + run]) & kStateMask) == kAbsent) {
        run++;
      }
      if (run == 0) {
        i++;
        continue;
      }
      rc = WriteFile(main, data + i * page_size, int(run * page_size), sqlite3_int64(pages[i] - 1) * page_size);
      for (size_t j = 0; j < run && rc == SQLITE_OK; j++) {
        map.Set(pages[i + j], kStored | kStoredSinceRecord | kUntouched | (interior[i + j] ? kInterior : 0));
      }
      i += run;
    }
  }
  if (rc == SQLITE_OK) Arrived(pages, count);
  if (rc == SQLITE_OK) FreeInstalledGaps(pages, count);
  return rc;
}

int StoredFile::ReadRemovals(uint64_t* removals) {
  *removals = map.Removals();
  return SQLITE_OK;
}

bool StoredFile::IsInteriorPage(uint32_t page, const uint8_t* data, std::vector<uint8_t>* scratch) {
  uint32_t page_size = map.PageSize();
  std::lock_guard<std::mutex> lock(codec_mutex);
  if (codec) {
    scratch->assign(data, data + page_size);
    if (sirannon_store_decrypt(codec, page, scratch->data(), int(page_size)) != SQLITE_OK) return page == 1;
    data = scratch->data();
  }
  uint8_t kind = data[page == 1 ? kFirstPageHeaderOffset : 0];
  return page == 1 || kind == kInteriorIndexPage || kind == kInteriorTablePage;
}

void StoredFile::Describe(const uint32_t* pages, size_t count, const uint8_t* data, CollectedPages* result) {
  uint32_t page_size = map.PageSize();
  std::vector<uint8_t> scratch;
  result->digests.resize(count * SIRANNON_DIGEST_BYTES);
  result->interior.resize(count);
  for (size_t i = 0; i < count; i++) {
    const uint8_t* image = data + i * page_size;
    sirannon_store_digest(pages[i], image, int(page_size), result->digests.data() + i * SIRANNON_DIGEST_BYTES);
    result->interior[i] = IsInteriorPage(pages[i], image, &scratch);
  }
}

int StoredFile::Collect(uint32_t limit, bool with_data, bool with_backlog, CollectedPages* result) {
  uint32_t page_size = map.PageSize();
  uint32_t count = map.PageCount();
  if (page_size == 0 || count == 0) return SQLITE_OK;
  std::vector<uint8_t> scratch;
  std::vector<uint8_t> image(page_size);
  if (with_data) {
    PageCounts counts = map.Counts();
    int64_t expected = counts.pending - (with_backlog ? 0 : counts.backlog);
    result->data.reserve(size_t(expected < limit ? expected : limit) * page_size);
  }
  int rc = SQLITE_OK;
  for (uint32_t step = 0; step < count && result->pages.size() < limit && rc == SQLITE_OK; step++) {
    uint32_t page = (collect_from + step) % count + 1;
    uint8_t value = map.Get(page);
    uint8_t state = value & kStateMask;
    if (state != kPending && state != kUnrecorded) continue;
    if ((value & kBacklog) && !with_backlog) continue;
    if (!map.Change(page, value, uint8_t((value & ~kStateMask) | kUploading))) continue;
    rc = ReadFile(main, image.data(), int(page_size), sqlite3_int64(page - 1) * page_size);
    result->pages.push_back(page);
    if (rc != SQLITE_OK) break;
    size_t digest_at = result->digests.size();
    result->digests.resize(digest_at + SIRANNON_DIGEST_BYTES);
    sirannon_store_digest(page, image.data(), int(page_size), result->digests.data() + digest_at);
    result->interior.push_back(IsInteriorPage(page, image.data(), &scratch));
    if (with_data) result->data.insert(result->data.end(), image.begin(), image.end());
  }
  if (rc != SQLITE_OK) {
    Settle(result->pages.data(), result->pages.size(), false);
    return rc;
  }
  if (!result->pages.empty()) collect_from = result->pages.back() % count;
  return SQLITE_OK;
}

void StoredFile::Settle(const uint32_t* pages, size_t count, bool stored) {
  for (size_t i = 0; i < count; i++) {
    uint8_t value = map.Get(pages[i]);
    while ((value & kStateMask) == kUploading) {
      uint8_t flags = value & (stored ? (kReferenced | kInterior) : uint8_t(~kStateMask));
      if (map.Change(pages[i], value, uint8_t(flags | (stored ? kStored : kPending)))) break;
      value = map.Get(pages[i]);
    }
  }
  if (stored) room.notify_all();
}

std::vector<uint32_t> StoredFile::Candidates(uint32_t limit, bool interior) {
  std::vector<uint32_t> result;
  uint32_t count = map.PageCount();
  if (count == 0) return result;
  if (map.FreeUnitPages() > 1) return CandidateUnits(limit, interior);
  uint32_t lock_page = map.LockPage();
  for (uint64_t step = 0; step < uint64_t(count) * 2 && result.size() < limit; step++) {
    uint32_t page = candidate_from % count + 1;
    candidate_from = page % count;
    uint8_t value = map.Get(page);
    if ((value & kStateMask) != kStored || page == 1 || page == lock_page) continue;
    if (value & kReferenced) {
      map.Change(page, value, uint8_t(value & ~kReferenced));
      continue;
    }
    if (((value & kInterior) && !interior) || Awaited(page)) continue;
    if (step >= count && std::find(result.begin(), result.end(), page) != result.end()) break;
    result.push_back(page);
  }
  std::sort(result.begin(), result.end());
  return result;
}

int StoredFile::Remove(const uint32_t* pages, size_t count, const uint8_t* digests, uint32_t* removed) {
  *removed = 0;
  if (plain) return SQLITE_OK;
  std::vector<uint32_t> removing;
  uint32_t page_size = map.PageSize();
  std::vector<uint8_t> image(page_size);
  for (size_t i = 0; i < count; i++) {
    uint8_t value = map.Get(pages[i]);
    if ((value & kStateMask) != kStored || pages[i] == 1 || pages[i] == map.LockPage()) continue;
    if (value & kUnverified) {
      if (!digests) continue;
      uint8_t digest[SIRANNON_DIGEST_BYTES];
      int rc = ReadFile(main, image.data(), int(page_size), sqlite3_int64(pages[i] - 1) * page_size);
      if (rc != SQLITE_OK) return rc;
      sirannon_store_digest(pages[i], image.data(), int(page_size), digest);
      if (memcmp(digest, digests + i * SIRANNON_DIGEST_BYTES, SIRANNON_DIGEST_BYTES) != 0) {
        map.Change(pages[i], value, uint8_t(kPending | (value & kInterior)));
        continue;
      }
    }
    if (map.Change(pages[i], value, uint8_t(kRemoving | (value & kInterior)))) removing.push_back(pages[i]);
  }
  if (removing.empty()) return SQLITE_OK;
  int rc = Flush();
  if (rc != SQLITE_OK) {
    for (uint32_t page : removing) Rescue(page);
    return rc;
  }
  return FreeRemoved(removing, removed);
}

int StoredFile::FreeRemoved(const std::vector<uint32_t>& pages, uint32_t* removed) {
  uint32_t page_size = map.PageSize();
  std::lock_guard<std::mutex> lock(content_mutex);
  int shared = map.ShareRemoval();
  if (shared != SQLITE_OK) {
    for (uint32_t page : pages) Rescue(page);
    return shared;
  }
  std::vector<uint32_t> absent;
  for (uint32_t page : pages) {
    uint8_t value = map.Get(page);
    if ((value & kStateMask) != kRemoving) continue;
    if (map.Change(page, value, uint8_t((value & ~kStateMask) | kAbsent))) absent.push_back(page);
  }
  map.NoteRemoval();
  for (size_t i = 0; i < absent.size();) {
    size_t start = i;
    PageRange range = {absent[i], absent[i]};
    do {
      while (i < absent.size() && absent[i] <= range.end) range.end = std::max(range.end, uint64_t(absent[i++]) + 1);
      range = WidenToUnits(range);
    } while (i < absent.size() && absent[i] <= range.end);
    int rc = sirannon_store_free_space(main, sqlite3_int64(range.first - 1) * page_size,
                                       sqlite3_int64(range.end - range.first) * page_size);
    if (rc != SQLITE_OK) return rc;
    *removed += uint32_t(i - start);
  }
  return SQLITE_OK;
}

std::vector<uint32_t> StoredFile::FindAbsent(uint32_t from, uint32_t limit) const {
  std::vector<uint32_t> result;
  uint32_t count = map.PageCount();
  for (uint32_t page = from == 0 ? 1 : from; page <= count && result.size() < limit; page++) {
    if (!IsPresent(map.Get(page))) result.push_back(page);
  }
  return result;
}

}  // namespace sirannon
