namespace sirannon {

static const uint32_t kWrittenTogetherBytes = 16 * 1024;

std::vector<uint32_t> StoredFile::CandidateUnits(uint32_t limit, bool interior) {
  std::vector<uint32_t> result;
  std::vector<uint32_t> stored;
  uint32_t count = map.PageCount();
  uint32_t unit = map.FreeUnitPages();
  uint32_t units = (count - 1) / unit + 1;
  uint32_t lock_page = map.LockPage();
  uint64_t chosen_pages = 0;
  bool clears_cache = int64_t(limit) >= map.Counts().cached;
  for (uint64_t step = 0; step < uint64_t(units) * 2 && chosen_pages < limit; step++) {
    uint32_t index = candidate_from / unit % units;
    candidate_from = (index + 1) % units * unit;
    uint32_t before = index * unit;
    uint32_t length = count - before < unit ? count - before : unit;
    bool in_use = false;
    bool frees_space = true;
    stored.clear();
    for (uint32_t page = before + 1; page <= before + length; page++) {
      uint8_t value = map.Get(page);
      if (!IsPresent(value)) continue;
      if ((value & kStateMask) != kStored || page == 1 || page == lock_page) {
        frees_space = false;
        continue;
      }
      if (value & kReferenced) {
        map.Change(page, value, uint8_t(value & ~kReferenced));
        in_use = true;
      } else if (((value & kInterior) && !interior) || Awaited(page)) {
        in_use = true;
      }
      stored.push_back(page);
    }
    if (in_use || stored.empty() || (!frees_space && !clears_cache)) continue;
    if (step >= units && std::find(result.begin(), result.end(), stored[0]) != result.end()) break;
    result.insert(result.end(), stored.begin(), stored.end());
    chosen_pages += unit;
  }
  std::sort(result.begin(), result.end());
  return result;
}

bool StoredFile::IsHole(uint64_t page) const {
  if (page > map.PageCount()) return true;
  return page != 1 && (map.Get(uint32_t(page)) & kStateMask) == kAbsent;
}

PageRange StoredFile::WidenToUnits(PageRange range) const {
  uint32_t unit = map.FreeUnitPages();
  while ((range.first - 1) % unit != 0 && IsHole(range.first - 1)) range.first--;
  while ((range.end - 1) % unit != 0 && IsHole(range.end)) range.end++;
  return range;
}

void StoredFile::NoteGaps(uint32_t first, uint32_t last) {
  if (SIRANNON_FILLED_GAP_BYTES == 0) return;
  std::lock_guard<std::mutex> lock(gaps_mutex);
  for (uint32_t page = first; page <= last; page++) beside_gaps.push_back(page);
}

void StoredFile::FreeInstalledGaps(const uint32_t* pages, size_t count) {
  if (SIRANNON_FILLED_GAP_BYTES == 0) return;
  {
    std::lock_guard<std::mutex> lock(record_mutex);
    if (!opened || plain || main->pMethods->xSync(main, SQLITE_SYNC_NORMAL) != SQLITE_OK) return;
  }
  FreeGaps(std::vector<uint32_t>(pages, pages + count));
}

void StoredFile::FreeGaps(std::vector<uint32_t> written) {
  if (SIRANNON_FILLED_GAP_BYTES == 0 || written.empty()) return;
  std::sort(written.begin(), written.end());
  uint64_t freed_until = 0;
  for (uint32_t page : written) {
    std::lock_guard<std::mutex> lock(content_mutex);
    uint32_t page_size = map.PageSize();
    uint32_t count = map.PageCount();
    if (!main || plain || page > count) return;
    uint64_t reach = SIRANNON_FILLED_GAP_BYTES / page_size;
    uint64_t unit = map.FreeUnitPages();
    uint64_t written_together = page_size < kWrittenTogetherBytes ? kWrittenTogetherBytes / page_size : 1;
    uint64_t block = (page - 1) / written_together * written_together + 1;
    uint64_t to = block + written_together + 1;
    uint64_t from = std::max(block - 1, std::max(freed_until, uint64_t(1)));
    while (from > freed_until && page - from < reach && IsHole(from) && IsHole(from - 1)) from--;
    for (uint64_t next = from; next < to && next <= count;) {
      PageRange gap = {next, next};
      while (gap.end <= count && gap.end < page + reach && IsHole(gap.end)) gap.end++;
      next = gap.end + 1;
      gap.first = (gap.first + unit - 2) / unit * unit + 1;
      gap.end = (gap.end - 1) / unit * unit + 1;
      if (gap.first >= gap.end) continue;
      sirannon_store_free_space(main, sqlite3_int64(gap.first - 1) * page_size,
                                sqlite3_int64(gap.end - gap.first) * page_size);
      freed_until = gap.end;
    }
  }
}

}  // namespace sirannon
