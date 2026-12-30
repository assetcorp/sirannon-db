namespace sirannon {

static Napi::Error StoredFileError(Napi::Env env, int code) {
  Napi::Error error = Napi::Error::New(env, sqlite3_errstr(code));
  error.Set("sqliteCode", Napi::Number::New(env, code));
  return error;
}

template <typename Result>
class StoredFileTask : public Napi::AsyncWorker {
public:
  using Work = std::function<int(StoredFile&, Result&)>;
  using Convert = std::function<Napi::Value(Napi::Env, Result&)>;

  StoredFileTask(Napi::Env env, std::shared_ptr<StoredFile> store, Work work, Convert convert)
      : Napi::AsyncWorker(env), deferred(Napi::Promise::Deferred::New(env)), store(std::move(store)),
        work(std::move(work)), convert(std::move(convert)) {}

  void Keep(Napi::Value value) { kept.push_back(Napi::Persistent(value.As<Napi::Object>())); }
  Napi::Promise Start() {
    Napi::Promise promise = deferred.Promise();
    Queue();
    return promise;
  }

protected:
  void Execute() override { code = work(*store, result); }
  void OnOK() override {
    if (code != SQLITE_OK) deferred.Reject(StoredFileError(Env(), code).Value());
    else deferred.Resolve(convert(Env(), result));
  }

private:
  Napi::Promise::Deferred deferred;
  std::shared_ptr<StoredFile> store;
  std::vector<Napi::ObjectReference> kept;
  Work work;
  Convert convert;
  Result result{};
  int code = SQLITE_OK;
};

static Napi::Uint32Array ToPages(Napi::Env env, const std::vector<uint32_t>& pages) {
  Napi::Uint32Array array = Napi::Uint32Array::New(env, pages.size());
  if (!pages.empty()) memcpy(array.Data(), pages.data(), pages.size() * sizeof(uint32_t));
  return array;
}

static Napi::Value ToBuffer(Napi::Env env, std::vector<uint8_t>& bytes) {
  std::vector<uint8_t>* held = new std::vector<uint8_t>(std::move(bytes));
  return Napi::Buffer<uint8_t>::NewOrCopy(
      env, held->data(), held->size(), [](Napi::Env, uint8_t*, std::vector<uint8_t>* owned) { delete owned; }, held);
}

class StoredPages : public Napi::ObjectWrap<StoredPages> {
public:
  static Napi::Function Init(Napi::Env env);
  static Napi::Value IsStored(const Napi::CallbackInfo& info);
  explicit StoredPages(const Napi::CallbackInfo& info);
  ~StoredPages() { Stop(); }

private:
  void Stop();
  bool Ready(const Napi::CallbackInfo& info);
  bool PagesAt(const Napi::CallbackInfo& info, size_t index, Napi::Uint32Array* pages);
  Napi::Value Call(const Napi::CallbackInfo& info, std::function<int(StoredFile&)> work);

  Napi::Value TakeRequests(const Napi::CallbackInfo& info);
  Napi::Value Install(const Napi::CallbackInfo& info);
  Napi::Value Fail(const Napi::CallbackInfo& info);
  Napi::Value Collect(const Napi::CallbackInfo& info);
  Napi::Value Describe(const Napi::CallbackInfo& info);
  Napi::Value Settle(const Napi::CallbackInfo& info);
  Napi::Value Candidates(const Napi::CallbackInfo& info);
  Napi::Value Remove(const Napi::CallbackInfo& info);
  Napi::Value FindAbsent(const Napi::CallbackInfo& info);
  Napi::Value Flush(const Napi::CallbackInfo& info);
  Napi::Value HoldCheckpoints(const Napi::CallbackInfo& info);
  Napi::Value ReleaseCheckpoints(const Napi::CallbackInfo& info);
  Napi::Value LimitPending(const Napi::CallbackInfo& info);
  Napi::Value RestoreLocalFile(const Napi::CallbackInfo& info);
  Napi::Value Status(const Napi::CallbackInfo& info);
  Napi::Value Abandon(const Napi::CallbackInfo& info);
  Napi::Value Close(const Napi::CallbackInfo& info);

  std::shared_ptr<StoredFile> store;
  Napi::ThreadSafeFunction waker;
  bool running = false;
};

Napi::Function StoredPages::Init(Napi::Env env) {
  return DefineClass(env, "StoredPages", {
    StaticMethod<&StoredPages::IsStored>("isStored"),
    InstanceMethod<&StoredPages::TakeRequests>("takeRequests"),
    InstanceMethod<&StoredPages::Install>("install"),
    InstanceMethod<&StoredPages::Fail>("fail"),
    InstanceMethod<&StoredPages::Collect>("collect"),
    InstanceMethod<&StoredPages::Describe>("describe"),
    InstanceMethod<&StoredPages::Settle>("settle"),
    InstanceMethod<&StoredPages::Candidates>("candidates"),
    InstanceMethod<&StoredPages::Remove>("remove"),
    InstanceMethod<&StoredPages::FindAbsent>("findAbsent"),
    InstanceMethod<&StoredPages::Flush>("flush"),
    InstanceMethod<&StoredPages::HoldCheckpoints>("holdCheckpoints"),
    InstanceMethod<&StoredPages::ReleaseCheckpoints>("releaseCheckpoints"),
    InstanceMethod<&StoredPages::LimitPending>("limitPending"),
    InstanceMethod<&StoredPages::RestoreLocalFile>("restoreLocalFile"),
    InstanceMethod<&StoredPages::Status>("status"),
    InstanceMethod<&StoredPages::Abandon>("abandon"),
    InstanceMethod<&StoredPages::Close>("close"),
  });
}

StoredPages::StoredPages(const Napi::CallbackInfo& info) : Napi::ObjectWrap<StoredPages>(info) {
  Napi::Env env = info.Env();
  if (info.Length() != 5 || !info[0].IsString() || !info[1].IsNumber() || !info[2].IsNumber() ||
      !info[3].IsNumber() || !info[4].IsFunction()) {
    Napi::TypeError::New(env, "Expected a path, a mode, a page size, a page count, and a function")
        .ThrowAsJavaScriptException();
    return;
  }
  sqlite3_vfs* vfs = nullptr;
  std::string path;
  int rc = UseStoredFileLayer(&vfs);
  if (rc == SQLITE_OK) rc = CanonicalPath(vfs, info[0].As<Napi::String>().Utf8Value(), &path);
  if (rc != SQLITE_OK) {
    StoredFileError(env, rc).ThrowAsJavaScriptException();
    return;
  }
  std::shared_ptr<StoredFile> file = std::make_shared<StoredFile>(vfs, path);
  if (FindStoredFile(path.c_str())) {
    StoredFileError(env, SQLITE_BUSY).ThrowAsJavaScriptException();
    return;
  }
  rc = file->Open(OpenMode(info[1].As<Napi::Number>().Int32Value()), info[2].As<Napi::Number>().Uint32Value(),
                  info[3].As<Napi::Number>().Uint32Value());
  if (rc == SQLITE_OK && !RegisterStoredFile(file)) rc = SQLITE_BUSY;
  if (rc != SQLITE_OK) {
    StoredFileError(env, rc).ThrowAsJavaScriptException();
    return;
  }
  waker = Napi::ThreadSafeFunction::New(env, info[4].As<Napi::Function>(), "sirannon-stored-pages", 0, 1);
  waker.Unref(env);
  running = true;
  Napi::ThreadSafeFunction call = waker;
  file->wake = [call]() mutable { call.NonBlockingCall(); };
  store = std::move(file);
}

void StoredPages::Stop() {
  if (!running) return;
  running = false;
  UnregisterStoredFile(store->Path());
  store->Abandon();
  waker.Release();
}

bool StoredPages::Ready(const Napi::CallbackInfo& info) {
  if (running) return true;
  StoredFileError(info.Env(), SQLITE_MISUSE).ThrowAsJavaScriptException();
  return false;
}

bool StoredPages::PagesAt(const Napi::CallbackInfo& info, size_t index, Napi::Uint32Array* pages) {
  if (!Ready(info)) return false;
  if (info.Length() > index && info[index].IsTypedArray() &&
      info[index].As<Napi::TypedArray>().TypedArrayType() == napi_uint32_array) {
    *pages = info[index].As<Napi::Uint32Array>();
    return true;
  }
  Napi::TypeError::New(info.Env(), "Expected a Uint32Array of page numbers").ThrowAsJavaScriptException();
  return false;
}

Napi::Value StoredPages::Call(const Napi::CallbackInfo& info, std::function<int(StoredFile&)> work) {
  if (!Ready(info)) return info.Env().Undefined();
  auto* task = new StoredFileTask<int>(
      info.Env(), store, [work = std::move(work)](StoredFile& file, int&) { return work(file); },
      [](Napi::Env env, int&) { return env.Undefined(); });
  return task->Start();
}

Napi::Value StoredPages::TakeRequests(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  return ToPages(info.Env(), store->TakeRequests());
}

Napi::Value StoredPages::Install(const Napi::CallbackInfo& info) {
  Napi::Uint32Array pages;
  if (!PagesAt(info, 0, &pages)) return info.Env().Undefined();
  size_t count = pages.ElementLength();
  size_t page_size = store->Status().page_size;
  if (info.Length() != 4 || !info[1].IsBuffer() || !info[2].IsBuffer() ||
      info[1].As<Napi::Buffer<uint8_t>>().Length() != count * page_size ||
      info[2].As<Napi::Buffer<uint8_t>>().Length() != count * SIRANNON_DIGEST_BYTES) {
    Napi::TypeError::New(info.Env(), "Expected the bytes and the digest of each page").ThrowAsJavaScriptException();
    return info.Env().Undefined();
  }
  const uint32_t* numbers = pages.Data();
  const uint8_t* data = info[1].As<Napi::Buffer<uint8_t>>().Data();
  const uint8_t* digests = info[2].As<Napi::Buffer<uint8_t>>().Data();
  bool all_interior = info[3].ToBoolean();
  auto* task = new StoredFileTask<std::vector<uint8_t>>(
      info.Env(), store,
      [numbers, count, data, digests, all_interior](StoredFile& file, std::vector<uint8_t>& failed) {
        failed.resize(count);
        return file.Install(numbers, count, data, digests, all_interior, failed.data());
      },
      [](Napi::Env env, std::vector<uint8_t>& failed) { return ToBuffer(env, failed); });
  for (size_t i = 0; i < 3; i++) task->Keep(info[i]);
  return task->Start();
}

Napi::Value StoredPages::IsStored(const Napi::CallbackInfo& info) {
  sqlite3_vfs* vfs = nullptr;
  std::string path;
  bool stored = false;
  int rc = UseStoredFileLayer(&vfs);
  if (rc == SQLITE_OK) rc = CanonicalPath(vfs, info[0].ToString().Utf8Value(), &path);
  if (rc == SQLITE_OK) rc = IsStoredFile(vfs, path, &stored);
  if (rc != SQLITE_OK) StoredFileError(info.Env(), rc).ThrowAsJavaScriptException();
  return Napi::Boolean::New(info.Env(), stored);
}

Napi::Value StoredPages::Fail(const Napi::CallbackInfo& info) {
  Napi::Uint32Array pages;
  if (!PagesAt(info, 0, &pages)) return info.Env().Undefined();
  store->Fail(pages.Data(), pages.ElementLength(), info[1].As<Napi::Number>().Int32Value());
  return info.Env().Undefined();
}

Napi::Value StoredPages::Collect(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  uint32_t limit = info[0].As<Napi::Number>().Uint32Value();
  bool with_data = info[1].ToBoolean();
  bool with_backlog = info[2].ToBoolean();
  auto* task = new StoredFileTask<CollectedPages>(
      info.Env(), store,
      [limit, with_data, with_backlog](StoredFile& file, CollectedPages& result) {
        return file.Collect(limit, with_data, with_backlog, &result);
      },
      [](Napi::Env env, CollectedPages& result) -> Napi::Value {
        Napi::Object object = Napi::Object::New(env);
        object.Set("pages", ToPages(env, result.pages));
        object.Set("digests", ToBuffer(env, result.digests));
        object.Set("interior", ToBuffer(env, result.interior));
        object.Set("data", ToBuffer(env, result.data));
        return object;
      });
  return task->Start();
}

Napi::Value StoredPages::Describe(const Napi::CallbackInfo& info) {
  Napi::Uint32Array pages;
  if (!PagesAt(info, 0, &pages)) return info.Env().Undefined();
  size_t count = pages.ElementLength();
  if (info.Length() != 2 || !info[1].IsBuffer() ||
      info[1].As<Napi::Buffer<uint8_t>>().Length() != count * store->Status().page_size) {
    Napi::TypeError::New(info.Env(), "Expected the bytes of each page").ThrowAsJavaScriptException();
    return info.Env().Undefined();
  }
  const uint32_t* numbers = pages.Data();
  const uint8_t* data = info[1].As<Napi::Buffer<uint8_t>>().Data();
  auto* task = new StoredFileTask<CollectedPages>(
      info.Env(), store,
      [numbers, count, data](StoredFile& file, CollectedPages& result) {
        file.Describe(numbers, count, data, &result);
        return SQLITE_OK;
      },
      [](Napi::Env env, CollectedPages& result) -> Napi::Value {
        Napi::Object object = Napi::Object::New(env);
        object.Set("digests", ToBuffer(env, result.digests));
        object.Set("interior", ToBuffer(env, result.interior));
        return object;
      });
  for (size_t i = 0; i < 2; i++) task->Keep(info[i]);
  return task->Start();
}

Napi::Value StoredPages::Settle(const Napi::CallbackInfo& info) {
  Napi::Uint32Array pages;
  if (PagesAt(info, 0, &pages)) store->Settle(pages.Data(), pages.ElementLength(), info[1].ToBoolean());
  return info.Env().Undefined();
}

Napi::Value StoredPages::Candidates(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  return ToPages(info.Env(), store->Candidates(info[0].As<Napi::Number>().Uint32Value(), info[1].ToBoolean()));
}

Napi::Value StoredPages::Remove(const Napi::CallbackInfo& info) {
  Napi::Uint32Array pages;
  if (!PagesAt(info, 0, &pages)) return info.Env().Undefined();
  size_t count = pages.ElementLength();
  const uint32_t* numbers = pages.Data();
  bool verified = info.Length() > 1 && info[1].IsBuffer();
  const uint8_t* digests = verified ? info[1].As<Napi::Buffer<uint8_t>>().Data() : nullptr;
  if (verified && info[1].As<Napi::Buffer<uint8_t>>().Length() != count * SIRANNON_DIGEST_BYTES) {
    Napi::TypeError::New(info.Env(), "Expected one digest for each page").ThrowAsJavaScriptException();
    return info.Env().Undefined();
  }
  auto* task = new StoredFileTask<uint32_t>(
      info.Env(), store,
      [numbers, count, digests](StoredFile& file, uint32_t& removed) {
        return file.Remove(numbers, count, digests, &removed);
      },
      [](Napi::Env env, uint32_t& removed) { return Napi::Number::New(env, removed); });
  task->Keep(info[0]);
  if (verified) task->Keep(info[1]);
  return task->Start();
}

Napi::Value StoredPages::FindAbsent(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  return ToPages(info.Env(), store->FindAbsent(info[0].As<Napi::Number>().Uint32Value(),
                                              info[1].As<Napi::Number>().Uint32Value()));
}

Napi::Value StoredPages::Flush(const Napi::CallbackInfo& info) {
  return Call(info, [](StoredFile& file) { return file.Flush(); });
}

Napi::Value StoredPages::HoldCheckpoints(const Napi::CallbackInfo& info) {
  return Napi::Boolean::New(info.Env(), Ready(info) && store->HoldCheckpoints());
}

Napi::Value StoredPages::ReleaseCheckpoints(const Napi::CallbackInfo& info) {
  if (running) store->ReleaseCheckpoints();
  return info.Env().Undefined();
}

Napi::Value StoredPages::LimitPending(const Napi::CallbackInfo& info) {
  if (Ready(info)) store->LimitPending(info[0].As<Napi::Number>().Int64Value());
  return info.Env().Undefined();
}

Napi::Value StoredPages::RestoreLocalFile(const Napi::CallbackInfo& info) {
  return Call(info, [](StoredFile& file) { return file.RestoreLocalFile(); });
}

Napi::Value StoredPages::Status(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  Napi::Env env = info.Env();
  StoredFileStatus status = store->Status();
  Napi::Object object = Napi::Object::New(env);
  object.Set("pageSize", Napi::Number::New(env, status.page_size));
  object.Set("pages", Napi::Number::New(env, double(status.counts.pages)));
  object.Set("stored", Napi::Number::New(env, double(status.counts.stored)));
  object.Set("pending", Napi::Number::New(env, double(status.counts.pending)));
  object.Set("backlog", Napi::Number::New(env, double(status.counts.backlog)));
  object.Set("logFrames", Napi::Number::New(env, double(status.log_frames)));
  object.Set("logFramesCopied", Napi::Number::New(env, double(status.log_frames_copied)));
  object.Set("verified", Napi::Boolean::New(env, store->Verified()));
  return object;
}

Napi::Value StoredPages::Abandon(const Napi::CallbackInfo& info) {
  if (running) store->Abandon();
  return info.Env().Undefined();
}

Napi::Value StoredPages::Close(const Napi::CallbackInfo& info) {
  if (!Ready(info)) return info.Env().Undefined();
  Napi::Value closing = Call(info, [](StoredFile& file) { return file.Close(); });
  Stop();
  return closing;
}

}  // namespace sirannon
