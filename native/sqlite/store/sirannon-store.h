#ifndef SIRANNON_STORE_H
#define SIRANNON_STORE_H

#include "sqlite3.h"

#ifdef __cplusplus
extern "C" {
#endif

#define SIRANNON_DIGEST_BYTES 16
#define SIRANNON_AHEAD_MAX_PAGES 256
#define SIRANNON_FCNTL_COPIES_WHOLE_COMMITS 0x5352434d
#ifndef SIRANNON_FREE_UNIT_BYTES
#ifdef _WIN32
#define SIRANNON_FREE_UNIT_BYTES 65536
#else
#define SIRANNON_FREE_UNIT_BYTES 4096
#endif
#endif
#ifndef SIRANNON_FILLED_GAP_BYTES
#ifdef __APPLE__
#define SIRANNON_FILLED_GAP_BYTES 16777216
#else
#define SIRANNON_FILLED_GAP_BYTES 0
#endif
#endif

typedef struct SirannonAheadState {
  unsigned int scanRoot;
  unsigned int scanParent;
  int scanIndex;
  int scanStreak;
  unsigned int lookupRoot;
  unsigned int lookupLeaf;
  int lookupIndex;
  int lookupStreak;
  unsigned int lastPage;
  int runStreak;
} SirannonAheadState;

typedef int (*SirannonLocalRead)(void *context, unsigned int page, unsigned char *buffer, int size);

int sirannon_store_ahead(sqlite3 *db, unsigned int page, SirannonAheadState *state,
                         SirannonLocalRead read, void *context, unsigned int *pages);
int sirannon_store_codec_clone(sqlite3 *db, void **codec);
void sirannon_store_codec_free(void *codec);
int sirannon_store_decrypt(void *codec, unsigned int page, unsigned char *data, int size);
sqlite3_file *sirannon_store_main_file(sqlite3 *db);
int sirannon_store_interrupted(sqlite3 *db);
void sirannon_store_digest(unsigned int page, const unsigned char *data, int size, unsigned char *digest);
int sirannon_store_allow_holes(sqlite3_file *file);
int sirannon_store_free_space(sqlite3_file *file, sqlite3_int64 offset, sqlite3_int64 size);

#ifdef __cplusplus
}
#endif

#endif
