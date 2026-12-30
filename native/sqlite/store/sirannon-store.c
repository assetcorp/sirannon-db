#include "sirannon-store.h"

#if SQLITE_OS_WIN
#include <winioctl.h>
#elif defined(__linux__)
#include <linux/falloc.h>
#endif

#define SIRANNON_LOOKUP_REACH 64
#define SIRANNON_LOOKUP_MAX_PAGES 32
#define SIRANNON_FIRST_WINDOW 4
#define SIRANNON_MAX_STREAK 6

typedef struct SirannonAhead {
  sqlite3 *db;
  BtShared *bt;
  SirannonAheadState *state;
  SirannonLocalRead read;
  void *context;
  unsigned int *pages;
  int count;
  int limit;
  u8 *scratch;
} SirannonAhead;

typedef struct SirannonNode {
  const u8 *data;
  int size;
  int header;
  int cells;
  int leaf;
  int intKey;
  DbPage *held;
} SirannonNode;

SQLITE_PRIVATE sqlite3_file *sirannonStoreRawFile(sqlite3_file *file){
  if( file && (file->pMethods==&mcIoMethodsGlobal1 ||
      file->pMethods==&mcIoMethodsGlobal2 ||
      file->pMethods==&mcIoMethodsGlobal3) ) return REALFILE(file);
  return 0;
}

sqlite3_file *sirannon_store_main_file(sqlite3 *db){
  sqlite3_file *file = 0;
  if( sqlite3_file_control(db, "main", SQLITE_FCNTL_FILE_POINTER, &file)!=SQLITE_OK ) return 0;
  return sirannonStoreRawFile(file);
}

int sirannon_store_interrupted(sqlite3 *db){
  return db!=0 && AtomicLoad(&db->u1.isInterrupted)!=0;
}

int sirannon_store_codec_clone(sqlite3 *db, void **codec){
  Codec *source;
  Codec *copy;
  int rc = SQLITE_OK;
  *codec = 0;
  sqlite3_mutex_enter(db->mutex);
  source = sqlite3mcGetCodec(db, "main");
  if( source!=0 && sqlite3mcIsEncrypted(source) && sqlite3mcHasReadCipher(source) ){
    copy = (Codec*)sqlite3_malloc(sizeof(Codec));
    rc = copy ? sqlite3mcCodecInit(copy) : SQLITE_NOMEM;
    if( rc==SQLITE_OK ) rc = sqlite3mcCodecCopy(copy, source);
    if( rc==SQLITE_OK ){
      sqlite3mcSetDb(copy, 0);
      *codec = copy;
    }else if( copy ){
      sqlite3mcCodecFree(copy);
    }
  }
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

void sirannon_store_codec_free(void *codec){
  if( codec ) sqlite3mcCodecFree(codec);
}

int sirannon_store_decrypt(void *codec, unsigned int page, unsigned char *data, int size){
  return sqlite3mcDecrypt((Codec*)codec, (int)page, data, size);
}

void sirannon_store_digest(unsigned int page, const unsigned char *data, int size, unsigned char *digest){
  sha256_ctx hash;
  unsigned char number[4];
  unsigned char full[32];
  sqlite3Put4byte(number, page);
  sha256_init(&hash);
  sha256_update(&hash, number, 4);
  sha256_update(&hash, data, (unsigned int)size);
  sha256_final(&hash, full);
  memcpy(digest, full, SIRANNON_DIGEST_BYTES);
}

int sirannon_store_allow_holes(sqlite3_file *file){
#if SQLITE_OS_WIN
  DWORD returned = 0;
  return DeviceIoControl(((winFile*)file)->h, FSCTL_SET_SPARSE, 0, 0, 0, 0, &returned, 0)
             ? SQLITE_OK : SQLITE_IOERR;
#else
  (void)file;
  return SQLITE_OK;
#endif
}

int sirannon_store_free_space(sqlite3_file *file, sqlite3_int64 offset, sqlite3_int64 size){
#if SQLITE_OS_WIN
  FILE_ZERO_DATA_INFORMATION range;
  DWORD returned = 0;
  if( sirannon_store_allow_holes(file)!=SQLITE_OK ) return SQLITE_IOERR;
  range.FileOffset.QuadPart = offset;
  range.BeyondFinalZero.QuadPart = offset + size;
  return DeviceIoControl(((winFile*)file)->h, FSCTL_SET_ZERO_DATA, &range, sizeof(range), 0, 0, &returned, 0)
             ? SQLITE_OK : SQLITE_IOERR;
#elif defined(__APPLE__)
  struct fpunchhole hole;
  memset(&hole, 0, sizeof(hole));
  hole.fp_offset = offset;
  hole.fp_length = size;
  return fcntl(((unixFile*)file)->h, F_PUNCHHOLE, &hole)==0 ? SQLITE_OK : SQLITE_IOERR;
#elif defined(__linux__)
  int rc;
  do{
    rc = fallocate(((unixFile*)file)->h, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, (off_t)offset, (off_t)size);
  }while( rc!=0 && errno==EINTR );
  return rc==0 ? SQLITE_OK : SQLITE_IOERR;
#else
  return SQLITE_IOERR;
#endif
}

static void sirannonStoreReleaseNode(SirannonNode *node){
  if( node->held ) sqlite3PagerUnref(node->held);
  node->held = 0;
}

static int sirannonStoreNodeAt(SirannonAhead *ahead, Pgno page, SirannonNode *node){
  int usable = (int)ahead->bt->usableSize;
  int kind;
  memset(node, 0, sizeof(*node));
  if( page<2 ) return 0;
  node->held = sqlite3PagerLookup(ahead->bt->pPager, page);
  if( node->held ){
    node->data = (const u8*)sqlite3PagerGetData(node->held);
  }else{
    int size = (int)ahead->bt->pageSize;
    Codec *codec = sqlite3mcGetCodec(ahead->db, "main");
    if( !ahead->read(ahead->context, page, ahead->scratch, size) ) return 0;
    if( codec!=0 && sqlite3mcIsEncrypted(codec) &&
        sqlite3mcDecrypt(codec, (int)page, ahead->scratch, size)!=SQLITE_OK ) return 0;
    node->data = ahead->scratch;
  }
  kind = node->data[0];
  node->size = usable;
  node->leaf = kind==PTF_INTKEY+PTF_LEAFDATA+PTF_LEAF || kind==PTF_ZERODATA+PTF_LEAF;
  node->intKey = (kind & PTF_INTKEY)!=0;
  node->header = node->leaf ? 8 : 12;
  node->cells = get2byte(&node->data[3]);
  if( (kind==2 || kind==5 || kind==10 || kind==13) && node->header+node->cells*2<=usable ) return 1;
  sirannonStoreReleaseNode(node);
  return 0;
}

static Pgno sirannonStoreChild(const SirannonNode *node, int index){
  int offset;
  if( node->leaf || index<0 || index>node->cells ) return 0;
  if( index==node->cells ) return get4byte(&node->data[8]);
  offset = get2byte(&node->data[node->header + index*2]);
  if( offset<node->header || offset+4>node->size ) return 0;
  return get4byte(&node->data[offset]);
}

static int sirannonStoreVarint(const SirannonNode *node, int offset, u64 *value){
  u8 copy[9] = {0};
  int available = node->size - offset;
  if( offset<0 || available<=0 ) return 0;
  memcpy(copy, &node->data[offset], available<9 ? available : 9);
  return sqlite3GetVarint(copy, value);
}

static int sirannonStoreChildIndex(const SirannonNode *node, i64 rowid){
  int low = 0;
  int high = node->cells;
  while( low<high ){
    int middle = (low + high) / 2;
    int offset = get2byte(&node->data[node->header + middle*2]);
    u64 key = 0;
    if( offset<node->header || !sirannonStoreVarint(node, offset+4, &key) ) return -1;
    if( (i64)key>=rowid ) high = middle; else low = middle + 1;
  }
  return low;
}

static int sirannonStoreRowid(const SirannonNode *node, int index, i64 *rowid){
  static const u8 widths[10] = {0, 1, 2, 3, 4, 6, 8, 8, 0, 0};
  u64 payload = 0, headerSize = 0, type = 0, skipped = 0;
  int offset, start, position, end, step, width, i;
  i64 value;
  if( index<0 || index>=node->cells ) return 0;
  offset = get2byte(&node->data[node->header + index*2]);
  if( offset<node->header ) return 0;
  if( !node->leaf ) offset += 4;
  step = sirannonStoreVarint(node, offset, &payload);
  start = offset + step;
  if( !step || payload>(u64)node->size || start+(int)payload>node->size ) return 0;
  step = sirannonStoreVarint(node, start, &headerSize);
  if( !step || headerSize>payload ) return 0;
  end = start + (int)headerSize;
  for(position = start + step; position<end; position += step){
    skipped += type>=12 ? (type-12)/2 : widths[type<10 ? type : 0];
    step = sirannonStoreVarint(node, position, &type);
    if( !step ) return 0;
  }
  if( type==8 || type==9 ){
    *rowid = (i64)type - 8;
    return 1;
  }
  if( type<1 || type>6 || headerSize+skipped+widths[type]!=payload ) return 0;
  width = widths[type];
  position = end + (int)skipped;
  value = (signed char)node->data[position];
  for(i = 1; i<width; i++) value = (i64)(((u64)value<<8) | node->data[position+i]);
  *rowid = value;
  return 1;
}

static void sirannonStoreAdd(SirannonAhead *ahead, Pgno page){
  int i;
  if( page<2 || page>ahead->bt->nPage || ahead->count>=ahead->limit ) return;
  for(i = 0; i<ahead->count; i++) if( ahead->pages[i]==page ) return;
  ahead->pages[ahead->count++] = page;
}

static int sirannonStoreWindow(int streak, int most){
  int window = SIRANNON_FIRST_WINDOW << (streak>SIRANNON_MAX_STREAK ? SIRANNON_MAX_STREAK : streak);
  return window<most ? window : most;
}

static void sirannonStoreScan(SirannonAhead *ahead, BtCursor *cursor){
  SirannonAheadState *state = ahead->state;
  MemPage *parent = cursor->apPage[cursor->iPage-1];
  int index = cursor->aiIdx[cursor->iPage-1];
  int sameRoot = state->scanRoot==cursor->pgnoRoot;
  int step = index - state->scanIndex;
  SirannonNode node;
  int direction = 1;
  int window, i;
  if( sameRoot && state->scanParent==parent->pgno && step!=0 && abs(step)<=SIRANNON_AHEAD_MAX_PAGES+1 ){
    direction = step>0 ? 1 : -1;
    state->scanStreak++;
  }else if( sameRoot && state->scanParent!=parent->pgno && state->scanStreak>0 &&
            (index==0 || index==parent->nCell) ){
    direction = index==0 ? 1 : -1;
  }else{
    state->scanStreak = 0;
  }
  state->scanRoot = cursor->pgnoRoot;
  state->scanParent = parent->pgno;
  state->scanIndex = index;
  if( state->scanStreak==0 ) return;
  if( !sirannonStoreNodeAt(ahead, parent->pgno, &node) ) return;
  window = sirannonStoreWindow(state->scanStreak, SIRANNON_AHEAD_MAX_PAGES);
  for(i = 1; i<=window; i++) sirannonStoreAdd(ahead, sirannonStoreChild(&node, index + i*direction));
  sirannonStoreReleaseNode(&node);
}

static Pgno sirannonStoreDescend(SirannonAhead *ahead, Pgno root, i64 rowid, int depth){
  Pgno page = root;
  int level;
  for(level = 0; level<depth; level++){
    SirannonNode node;
    int index;
    Pgno child;
    if( !sirannonStoreNodeAt(ahead, page, &node) || node.leaf || !node.intKey ){
      sirannonStoreReleaseNode(&node);
      return level==0 ? 0 : page;
    }
    index = sirannonStoreChildIndex(&node, rowid);
    child = index<0 ? 0 : sirannonStoreChild(&node, index);
    sirannonStoreReleaseNode(&node);
    if( child==0 ) return 0;
    page = child;
  }
  return page;
}

static int sirannonStoreLookup(SirannonAhead *ahead, BtCursor *table, Pgno missed){
  SirannonAheadState *state = ahead->state;
  BtCursor *index;
  for(index = ahead->bt->pCursor; index; index = index->pNext){
    SirannonNode node;
    MemPage *leaf = index->pPage;
    i64 rowid = 0;
    int direction, window, step, i;
    if( index->curIntKey || index->eState!=CURSOR_VALID || !leaf || !leaf->isInit || !leaf->leaf ) continue;
    if( leaf->pgno<2 || !sirannonStoreNodeAt(ahead, leaf->pgno, &node) ) continue;
    if( !node.held || !sirannonStoreRowid(&node, index->ix, &rowid) ||
        sirannonStoreDescend(ahead, table->pgnoRoot, rowid, table->iPage)!=missed ){
      sirannonStoreReleaseNode(&node);
      continue;
    }
    step = index->ix - state->lookupIndex;
    if( state->lookupRoot==index->pgnoRoot && state->lookupLeaf==leaf->pgno &&
        step!=0 && abs(step)<=SIRANNON_LOOKUP_REACH ){
      state->lookupStreak++;
    }else if( state->lookupRoot!=index->pgnoRoot || state->lookupLeaf==leaf->pgno ||
              (index->ix>0 && index->ix<node.cells-1) ){
      state->lookupStreak = 0;
    }
    direction = state->lookupLeaf==leaf->pgno ? (step<0 ? -1 : 1) : (index->ix==0 ? 1 : -1);
    state->lookupRoot = index->pgnoRoot;
    state->lookupLeaf = leaf->pgno;
    state->lookupIndex = index->ix;
    if( state->lookupStreak>0 ){
      window = sirannonStoreWindow(state->lookupStreak, SIRANNON_LOOKUP_MAX_PAGES);
      for(i = 1; i<=window; i++){
        if( !sirannonStoreRowid(&node, index->ix + i*direction, &rowid) ) break;
        sirannonStoreAdd(ahead, sirannonStoreDescend(ahead, table->pgnoRoot, rowid, table->iPage));
      }
    }
    sirannonStoreReleaseNode(&node);
    return 1;
  }
  return 0;
}

int sirannon_store_ahead(sqlite3 *db, unsigned int page, SirannonAheadState *state,
                         SirannonLocalRead read, void *context, unsigned int *pages){
  SirannonAhead ahead;
  BtCursor *cursor;
  Btree *tree = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  int window, i;
  if( tree==0 || tree->pBt==0 || tree->pBt->pageSize==0 ) return 0;
  memset(&ahead, 0, sizeof(ahead));
  ahead.db = db;
  ahead.bt = tree->pBt;
  ahead.state = state;
  ahead.read = read;
  ahead.context = context;
  ahead.pages = pages;
  ahead.limit = SIRANNON_AHEAD_MAX_PAGES;
  ahead.scratch = (u8*)sqlite3_malloc64(ahead.bt->pageSize);
  if( !ahead.scratch ) return 0;
  for(cursor = ahead.bt->pCursor; cursor; cursor = cursor->pNext){
    MemPage *parent = cursor->iPage>0 ? cursor->apPage[cursor->iPage-1] : 0;
    SirannonNode node;
    Pgno child;
    if( cursor->eState!=CURSOR_VALID || !parent || !parent->isInit || parent->leaf || parent->pgno<2 ) continue;
    if( !sirannonStoreNodeAt(&ahead, parent->pgno, &node) || !node.held ){
      sirannonStoreReleaseNode(&node);
      continue;
    }
    child = sirannonStoreChild(&node, cursor->aiIdx[cursor->iPage-1]);
    sirannonStoreReleaseNode(&node);
    if( child!=page ) continue;
    if( !cursor->curIntKey || !sirannonStoreLookup(&ahead, cursor, page) ) sirannonStoreScan(&ahead, cursor);
    sqlite3_free(ahead.scratch);
    state->lastPage = page;
    state->runStreak = 0;
    return ahead.count;
  }
  sqlite3_free(ahead.scratch);
  state->runStreak = page==state->lastPage+1 ? state->runStreak+1 : 0;
  if( state->runStreak>0 ){
    window = sirannonStoreWindow(state->runStreak, SIRANNON_AHEAD_MAX_PAGES);
    for(i = 1; i<=window; i++) sirannonStoreAdd(&ahead, page+i);
    state->lastPage = page + (unsigned int)window;
  }else{
    state->lastPage = page;
  }
  return ahead.count;
}
