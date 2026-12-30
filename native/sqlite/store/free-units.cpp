namespace sirannon {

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

PageRange StoredFile::WidenToUnits(PageRange range) const {
  uint32_t unit = map.FreeUnitPages();
  uint32_t count = map.PageCount();
  auto is_absent = [&](uint64_t page) {
    return page > count || (map.Get(uint32_t(page)) & kStateMask) == kAbsent;
  };
  while ((range.first - 1) % unit != 0 && is_absent(range.first - 1)) range.first--;
  while ((range.end - 1) % unit != 0 && is_absent(range.end)) range.end++;
  return range;
}

}  // namespace sirannon
