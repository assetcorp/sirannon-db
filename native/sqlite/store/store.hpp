#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "sirannon-store.h"
#include "page-map.hpp"
#include "stored-file.hpp"
#include "page-map.cpp"
#include "stored-file.cpp"
#include "stored-pages.cpp"
#include "stored-vfs.cpp"
#include "stored-pages-binding.cpp"
