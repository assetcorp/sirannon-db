#pragma once

namespace sirannon {

void AcceptThreadInterrupts(Napi::Env env);
bool RunThreadInterrupts();

}  // namespace sirannon
