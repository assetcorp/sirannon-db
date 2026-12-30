namespace sirannon {

struct InterruptibleThread {
  napi_env env = nullptr;
  napi_ref empty_function = nullptr;
};

static thread_local InterruptibleThread this_thread;

static void ForgetThread(void* env) {
  if (this_thread.env == env) this_thread = InterruptibleThread();
}

void AcceptThreadInterrupts(Napi::Env env) {
  InterruptibleThread thread;
  napi_value empty_function = env.RunScript("(function () {})");
  if (napi_create_reference(env, empty_function, 1, &thread.empty_function) != napi_ok) return;
  thread.env = env;
  if (napi_add_env_cleanup_hook(env, ForgetThread, static_cast<napi_env>(env)) == napi_ok) this_thread = thread;
}

bool RunThreadInterrupts() {
  napi_env env = this_thread.env;
  bool has_exception = false;
  if (!env || napi_is_exception_pending(env, &has_exception) != napi_ok || has_exception) return true;
  napi_handle_scope scope;
  if (napi_open_handle_scope(env, &scope) != napi_ok) return true;
  napi_value receiver;
  napi_value empty_function;
  bool runs = napi_get_undefined(env, &receiver) == napi_ok &&
              napi_get_reference_value(env, this_thread.empty_function, &empty_function) == napi_ok &&
              napi_call_function(env, receiver, empty_function, 0, nullptr, nullptr) == napi_ok;
  napi_close_handle_scope(env, scope);
  return runs;
}

}  // namespace sirannon
