extern "C" int sqlite3mc_vfs_create(const char* zVfsReal, int makeDefault);

namespace sirannon {

static const char kStoredVfsName[] = "sirannon-stored";
static const char kCipherVfsPrefix[] = "multipleciphers-";
static const int kWrappedIoVersion = 2;

struct StoredFileRegistry {
  std::mutex mutex;
  std::map<std::string, std::shared_ptr<StoredFile>> files;
};

static StoredFileRegistry& RegistryWithoutExitHandler() {
  alignas(StoredFileRegistry) static unsigned char memory[sizeof(StoredFileRegistry)];
  static StoredFileRegistry* registry = new (memory) StoredFileRegistry();
  return *registry;
}

static sqlite3_vfs* wrapped_vfs = nullptr;
static sqlite3_vfs stored_vfs;

static StoredConnection* Connection(sqlite3_file* file) { return reinterpret_cast<StoredConnection*>(file); }
static StoredFile* Store(sqlite3_file* file) { return Connection(file)->store->get(); }
static sqlite3_file* Real(sqlite3_file* file) { return Connection(file)->real; }

static int CloseConnection(sqlite3_file* file) {
  StoredConnection* connection = Connection(file);
  Store(file)->LeaveLog(connection);
  int rc = connection->real->pMethods->xClose(connection->real);
  delete connection->ahead;
  delete connection->store;
  connection->base.pMethods = nullptr;
  return rc;
}

static int ReadConnection(sqlite3_file* file, void* buffer, int size, sqlite3_int64 offset) {
  return Store(file)->Read(Connection(file), buffer, size, offset);
}

static int WriteConnection(sqlite3_file* file, const void* buffer, int size, sqlite3_int64 offset) {
  return Store(file)->Write(Connection(file), buffer, size, offset);
}

static int TruncateConnection(sqlite3_file* file, sqlite3_int64 size) {
  return Store(file)->Truncate(Connection(file), size);
}

static int SyncConnection(sqlite3_file* file, int flags) {
  return Store(file)->Sync(flags & ~SQLITE_SYNC_DATAONLY);
}

static int SizeConnection(sqlite3_file* file, sqlite3_int64* size) {
  return Real(file)->pMethods->xFileSize(Real(file), size);
}

static int LockConnection(sqlite3_file* file, int level) { return Real(file)->pMethods->xLock(Real(file), level); }

static int UnlockConnection(sqlite3_file* file, int level) { return Real(file)->pMethods->xUnlock(Real(file), level); }

static int CheckConnection(sqlite3_file* file, int* held) {
  return Real(file)->pMethods->xCheckReservedLock(Real(file), held);
}

static int ControlConnection(sqlite3_file* file, int operation, void* argument) {
  if (operation == SQLITE_FCNTL_PDB) Connection(file)->db = *static_cast<sqlite3**>(argument);
  if (operation == SIRANNON_FCNTL_COPIES_WHOLE_COMMITS) {
    *static_cast<int*>(argument) = 1;
    return SQLITE_OK;
  }
  return Real(file)->pMethods->xFileControl(Real(file), operation, argument);
}

static int SectorConnection(sqlite3_file* file) { return Real(file)->pMethods->xSectorSize(Real(file)); }

static int DeviceConnection(sqlite3_file* file) { return Real(file)->pMethods->xDeviceCharacteristics(Real(file)); }

static int MapLogConnection(sqlite3_file* file, int region, int size, int extend, void volatile** mapped) {
  int rc = Real(file)->pMethods->xShmMap(Real(file), region, size, extend, mapped);
  if (rc == SQLITE_OK && region == 0) Store(file)->ShareLog(Connection(file), *mapped);
  return rc;
}

static int LockLogConnection(sqlite3_file* file, int offset, int count, int flags) {
  return Store(file)->LockLog(Connection(file), offset, count, flags);
}

static void BarrierConnection(sqlite3_file* file) { Real(file)->pMethods->xShmBarrier(Real(file)); }

static int UnmapLogConnection(sqlite3_file* file, int remove) {
  Store(file)->LeaveLog(Connection(file));
  return Real(file)->pMethods->xShmUnmap(Real(file), remove);
}

static const sqlite3_io_methods kStoredMethods = {
    kWrappedIoVersion, CloseConnection,   ReadConnection,    WriteConnection,   TruncateConnection,
    SyncConnection,    SizeConnection,    LockConnection,    UnlockConnection,  CheckConnection,
    ControlConnection, SectorConnection,  DeviceConnection,  MapLogConnection,  LockLogConnection,
    BarrierConnection, UnmapLogConnection, nullptr,          nullptr,
};

static int OpenConnection(sqlite3_vfs*, const char* name, sqlite3_file* file, int flags, int* opened) {
  std::shared_ptr<StoredFile> store;
  if (name && (flags & SQLITE_OPEN_MAIN_DB)) store = FindStoredFile(name);
  if (!store) return wrapped_vfs->xOpen(wrapped_vfs, name, file, flags, opened);
  StoredConnection* connection = Connection(file);
  memset(connection, 0, sizeof(*connection));
  connection->real = reinterpret_cast<sqlite3_file*>(connection + 1);
  memset(connection->real, 0, wrapped_vfs->szOsFile);
  int rc = wrapped_vfs->xOpen(wrapped_vfs, name, connection->real, flags, opened);
  if (rc != SQLITE_OK) return rc;
  rc = store->Admit(connection->real);
  if (rc != SQLITE_OK) {
    connection->real->pMethods->xClose(connection->real);
    return rc;
  }
  connection->ahead = new SirannonAheadState();
  connection->store = new std::shared_ptr<StoredFile>(std::move(store));
  connection->base.pMethods = &kStoredMethods;
  return SQLITE_OK;
}

std::shared_ptr<StoredFile> FindStoredFile(const char* path) {
  StoredFileRegistry& registry = RegistryWithoutExitHandler();
  std::lock_guard<std::mutex> lock(registry.mutex);
  auto entry = registry.files.find(path);
  return entry == registry.files.end() ? nullptr : entry->second;
}

bool RegisterStoredFile(const std::shared_ptr<StoredFile>& store) {
  StoredFileRegistry& registry = RegistryWithoutExitHandler();
  std::lock_guard<std::mutex> lock(registry.mutex);
  return registry.files.emplace(store->Path(), store).second;
}

void UnregisterStoredFile(const std::string& path) {
  StoredFileRegistry& registry = RegistryWithoutExitHandler();
  std::lock_guard<std::mutex> lock(registry.mutex);
  registry.files.erase(path);
}

int UseStoredFileLayer(sqlite3_vfs** real) {
  std::lock_guard<std::mutex> lock(RegistryWithoutExitHandler().mutex);
  if (!wrapped_vfs) {
    sqlite3_vfs* current = sqlite3_vfs_find(nullptr);
    if (!current) return SQLITE_NOTFOUND;
    size_t prefix = sizeof(kCipherVfsPrefix) - 1;
    if (strncmp(current->zName, kCipherVfsPrefix, prefix) != 0) return SQLITE_NOTFOUND;
    sqlite3_vfs* base = sqlite3_vfs_find(current->zName + prefix);
    if (!base) return SQLITE_NOTFOUND;
    stored_vfs = *base;
    stored_vfs.pNext = nullptr;
    stored_vfs.zName = kStoredVfsName;
    stored_vfs.szOsFile = int(sizeof(StoredConnection)) + base->szOsFile;
    stored_vfs.xOpen = OpenConnection;
    wrapped_vfs = base;
    int rc = sqlite3_vfs_register(&stored_vfs, 0);
    if (rc == SQLITE_OK) rc = sqlite3mc_vfs_create(kStoredVfsName, 1);
    if (rc != SQLITE_OK) {
      wrapped_vfs = nullptr;
      return rc;
    }
  }
  *real = wrapped_vfs;
  return SQLITE_OK;
}

int CanonicalPath(sqlite3_vfs* vfs, const std::string& path, std::string* result) {
  std::vector<char> full(size_t(vfs->mxPathname) + 2, 0);
  int rc = vfs->xFullPathname(vfs, path.c_str(), vfs->mxPathname + 1, full.data());
  if ((rc & 0xff) != SQLITE_OK && rc != SQLITE_OK_SYMLINK) return rc;
  *result = full.data();
  return SQLITE_OK;
}

int IsStoredFile(sqlite3_vfs* vfs, const std::string& path, bool* stored) {
  *stored = false;
  int exists = 0;
  int rc = vfs->xAccess(vfs, path.c_str(), SQLITE_ACCESS_EXISTS, &exists);
  if (rc != SQLITE_OK || !exists) return rc;
  sqlite3_filename name = sqlite3_create_filename(path.c_str(), "", "", 0, nullptr);
  sqlite3_file* file = static_cast<sqlite3_file*>(sqlite3_malloc(vfs->szOsFile));
  if (!name || !file) {
    sqlite3_free(file);
    if (name) sqlite3_free_filename(name);
    return SQLITE_NOMEM;
  }
  memset(file, 0, vfs->szOsFile);
  rc = vfs->xOpen(vfs, name, file, SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB, nullptr);
  if (rc == SQLITE_OK) {
    char start[kFileStartBytes] = {0};
    rc = file->pMethods->xRead(file, start, kFileStartBytes, 0);
    if (rc == SQLITE_IOERR_SHORT_READ) rc = SQLITE_OK;
    *stored = rc == SQLITE_OK && memcmp(start, kStoredFileMagic, kFileStartBytes) == 0;
  }
  if (file->pMethods) file->pMethods->xClose(file);
  sqlite3_free(file);
  sqlite3_free_filename(name);
  return rc;
}

StoredConnection* StoredConnectionOf(sqlite3* db) {
  sqlite3_file* file = sirannon_store_main_file(db);
  if (!file || file->pMethods != &kStoredMethods) return nullptr;
  return Connection(file);
}

}  // namespace sirannon
