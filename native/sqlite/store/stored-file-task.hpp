#pragma once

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

static uint64_t ToRemovals(const Napi::Value& value) {
  bool lossless = false;
  return value.As<Napi::BigInt>().Uint64Value(&lossless);
}

static Napi::Value ToBuffer(Napi::Env env, std::vector<uint8_t>& bytes) {
  std::vector<uint8_t>* held = new std::vector<uint8_t>(std::move(bytes));
  return Napi::Buffer<uint8_t>::NewOrCopy(
      env, held->data(), held->size(), [](Napi::Env, uint8_t*, std::vector<uint8_t>* owned) { delete owned; }, held);
}

}  // namespace sirannon
