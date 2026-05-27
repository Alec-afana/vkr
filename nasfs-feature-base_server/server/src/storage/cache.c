/* server/src/storage/cache.c -- 2Q block cache implementation
   Copyright (C) 2025 NASFS Authors

   This file is part of NASFS server.
   Implements a 2Q block cache with metadata caching for
   network-attached storage.  Uses hash tables with chaining for O(1)
   lookups and doubly-linked lists for eviction ordering.

   A1 (probationary) is a FIFO queue: new entries are inserted at the
   head and evicted from the tail; accesses do NOT reorder.
   Am (protected) is an LRU queue: accesses move entries to the head;
   eviction removes from the tail.  On A1 hit the entry is promoted
   to Am.  */

#include "storage/cache.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "logging/log.h"

/* ---- Hash function ---- */

/* DJB2 hash function for strings.
   Produces a well-distributed hash value for cache key lookups.  */
static size_t
hash_djb2(const char *str, size_t table_size)
{
  size_t hash = 5381;
  int c;
  while ((c = (unsigned char)*str++))
    hash = ((hash << 5) + hash) + c; /* hash * 33 + c */
  return hash % table_size;
}

/* ---- Block cache internal helpers ---- */

/* Create and initialize a single-level block cache.
   CAPACITY is the max number of entries, HASH_SIZE the number of hash
   buckets, BLOCK_SIZE the data block alignment, TTL the time-to-live
   in seconds (0 for no expiry), and IS_LRU selects the eviction
   policy: 1 for LRU (Am), 0 for FIFO (A1).
   Returns a pointer to the new cache, or NULL on failure.  */
static block_cache_t *
block_cache_create(size_t capacity, size_t hash_size, size_t block_size,
                   int ttl, int is_lru)
{
  block_cache_t *cache = calloc(1, sizeof(block_cache_t));
  if (!cache)
    return NULL;

  cache->buckets = calloc(hash_size, sizeof(cache_entry_t *));
  if (!cache->buckets) {
    free(cache);
    return NULL;
  }

  cache->hash_size = hash_size;
  cache->capacity = capacity;
  cache->count = 0;
  cache->block_size = block_size;
  cache->ttl = ttl;
  cache->is_lru = is_lru;
  cache->lru_head = NULL;
  cache->lru_tail = NULL;
  cache->stat_hits = 0;
  cache->stat_misses = 0;
  cache->stat_evictions = 0;
  cache->stat_invalidations = 0;

  if (pthread_rwlock_init(&cache->lock, NULL) != 0) {
    free(cache->buckets);
    free(cache);
    return NULL;
  }

  return cache;
}

/* Free a single cache entry and its data.  */
static void
cache_entry_free(cache_entry_t *entry)
{
  if (!entry)
    return;
  free(entry->key);
  free(entry->data);
  free(entry);
}

/* Remove ENTRY from the doubly-linked list of CACHE.
   Does not free the entry.  */
static void
lru_remove(block_cache_t *cache, cache_entry_t *entry)
{
  if (entry->lru_prev)
    entry->lru_prev->lru_next = entry->lru_next;
  else
    cache->lru_head = entry->lru_next;

  if (entry->lru_next)
    entry->lru_next->lru_prev = entry->lru_prev;
  else
    cache->lru_tail = entry->lru_prev;

  entry->lru_prev = NULL;
  entry->lru_next = NULL;
}

/* Move ENTRY to the head (MRU position) of the list of CACHE.  */
static void
lru_move_to_head(block_cache_t *cache, cache_entry_t *entry)
{
  if (cache->lru_head == entry)
    return; /* Already at head */

  /* Remove from current position */
  lru_remove(cache, entry);

  /* Insert at head */
  entry->lru_prev = NULL;
  entry->lru_next = cache->lru_head;
  if (cache->lru_head)
    cache->lru_head->lru_prev = entry;
  cache->lru_head = entry;

  if (!cache->lru_tail)
    cache->lru_tail = entry;
}

/* Insert ENTRY at the head of the list of CACHE.
   Used for newly created entries.  */
static void
lru_push_front(block_cache_t *cache, cache_entry_t *entry)
{
  entry->lru_prev = NULL;
  entry->lru_next = cache->lru_head;
  if (cache->lru_head)
    cache->lru_head->lru_prev = entry;
  cache->lru_head = entry;

  if (!cache->lru_tail)
    cache->lru_tail = entry;
}

/* Remove ENTRY from its hash bucket chain in CACHE.  */
static void
hash_remove(block_cache_t *cache, cache_entry_t *entry)
{
  size_t idx = hash_djb2(entry->key, cache->hash_size);
  cache_entry_t *prev = NULL;
  cache_entry_t *cur = cache->buckets[idx];

  while (cur) {
    if (cur == entry) {
      if (prev)
        prev->hash_next = cur->hash_next;
      else
        cache->buckets[idx] = cur->hash_next;
      cur->hash_next = NULL;
      return;
    }
    prev = cur;
    cur = cur->hash_next;
  }
}

/* Find an entry by KEY in the hash table of CACHE.
   Returns the entry if found, or NULL.  */
static cache_entry_t *
hash_find(block_cache_t *cache, const char *key)
{
  size_t idx = hash_djb2(key, cache->hash_size);
  cache_entry_t *cur = cache->buckets[idx];

  while (cur) {
    if (strcmp(cur->key, key) == 0)
      return cur;
    cur = cur->hash_next;
  }
  return NULL;
}

/* Insert ENTRY into the hash table of CACHE.  */
static void
hash_insert(block_cache_t *cache, cache_entry_t *entry)
{
  size_t idx = hash_djb2(entry->key, cache->hash_size);
  entry->hash_next = cache->buckets[idx];
  cache->buckets[idx] = entry;
}

/* Check if ENTRY has expired based on the TTL setting of CACHE.
   Returns 1 if expired, 0 otherwise.  */
static int
entry_expired(block_cache_t *cache, cache_entry_t *entry)
{
  if (cache->ttl <= 0)
    return 0;
  return (time(NULL) - entry->last_access) > cache->ttl;
}

/* Evict the tail entry from CACHE.
   For LRU (Am) this is the least recently used; for FIFO (A1) this is
   the oldest entry.  Removes from both list and hash, then frees.  */
static void
block_cache_evict_tail(block_cache_t *cache)
{
  cache_entry_t *victim = cache->lru_tail;
  if (!victim)
    return;

  log_all(LOG_DEBUG, "Cache evicting entry: %s", victim->key);

  lru_remove(cache, victim);
  hash_remove(cache, victim);
  cache_entry_free(victim);
  cache->count--;
  cache->stat_evictions++;
}

/* Destroy a single-level block cache and all its entries.  */
static void
block_cache_destroy(block_cache_t *cache)
{
  if (!cache)
    return;

  /* Free all entries by walking the list */
  cache_entry_t *cur = cache->lru_head;
  while (cur) {
    cache_entry_t *next = cur->lru_next;
    cache_entry_free(cur);
    cur = next;
  }

  pthread_rwlock_destroy(&cache->lock);
  free(cache->buckets);
  free(cache);
}

/* ---- Block cache public operations ---- */

/* Look up KEY in the block cache.
   On hit, copies data into BUF and sets *SIZE.  If the cache uses LRU
   policy (Am), the entry is moved to the head.  For FIFO (A1) the
   entry position is unchanged.
   Returns 0 on hit, -1 on miss.  */
static int
block_cache_get(block_cache_t *cache, const char *key, unsigned char *buf,
                size_t *size)
{
  pthread_rwlock_wrlock(&cache->lock);

  cache_entry_t *entry = hash_find(cache, key);
  if (!entry || entry->state == CACHE_ENTRY_INVALID) {
    cache->stat_misses++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Check TTL expiry */
  if (entry_expired(cache, entry)) {
    log_all(LOG_DEBUG, "Cache entry expired: %s", key);
    lru_remove(cache, entry);
    hash_remove(cache, entry);
    cache_entry_free(entry);
    cache->count--;
    cache->stat_misses++;
    cache->stat_invalidations++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Cache hit: copy data and optionally update position */
  memcpy(buf, entry->data, entry->data_size);
  *size = entry->data_size;
  entry->last_access = time(NULL);

  if (cache->is_lru)
    lru_move_to_head(cache, entry);

  cache->stat_hits++;
  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* Look up KEY in the block cache without moving it in the list.
   Used for A1 (FIFO) probing before promotion to Am.
   Returns 0 on hit, -1 on miss.  */
static int
block_cache_get_no_move(block_cache_t *cache, const char *key,
                        unsigned char *buf, size_t *size)
{
  pthread_rwlock_wrlock(&cache->lock);

  cache_entry_t *entry = hash_find(cache, key);
  if (!entry || entry->state == CACHE_ENTRY_INVALID) {
    cache->stat_misses++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Check TTL expiry */
  if (entry_expired(cache, entry)) {
    log_all(LOG_DEBUG, "Cache entry expired: %s", key);
    lru_remove(cache, entry);
    hash_remove(cache, entry);
    cache_entry_free(entry);
    cache->count--;
    cache->stat_misses++;
    cache->stat_invalidations++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Copy data without touching the list order */
  memcpy(buf, entry->data, entry->data_size);
  *size = entry->data_size;
  entry->last_access = time(NULL);
  cache->stat_hits++;
  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* Insert or update KEY in the block cache with DATA of SIZE bytes.
   New entries are always inserted at the head.  If the cache is full,
   the tail entry is evicted first.
   Returns 0 on success, -1 on failure.  */
static int
block_cache_put(block_cache_t *cache, const char *key,
                const unsigned char *data, size_t size)
{
  pthread_rwlock_wrlock(&cache->lock);

  /* Check if key already exists */
  cache_entry_t *existing = hash_find(cache, key);
  if (existing) {
    /* Update existing entry */
    unsigned char *new_data = malloc(size);
    if (!new_data) {
      pthread_rwlock_unlock(&cache->lock);
      return -1;
    }
    free(existing->data);
    existing->data = new_data;
    memcpy(existing->data, data, size);
    existing->data_size = size;
    existing->state = CACHE_ENTRY_VALID;
    existing->last_access = time(NULL);
    existing->last_modify = time(NULL);
    existing->version++;
    lru_move_to_head(cache, existing);
    pthread_rwlock_unlock(&cache->lock);
    return 0;
  }

  /* Evict if at capacity */
  while (cache->count >= cache->capacity)
    block_cache_evict_tail(cache);

  /* Create new entry */
  cache_entry_t *entry = calloc(1, sizeof(cache_entry_t));
  if (!entry) {
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  entry->key = strdup(key);
  if (!entry->key) {
    free(entry);
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  entry->data = malloc(size);
  if (!entry->data) {
    free(entry->key);
    free(entry);
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  memcpy(entry->data, data, size);
  entry->data_size = size;
  entry->state = CACHE_ENTRY_VALID;
  entry->last_access = time(NULL);
  entry->last_modify = time(NULL);
  entry->version = 1;

  /* Insert into hash table and list */
  hash_insert(cache, entry);
  lru_push_front(cache, entry);
  cache->count++;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* Invalidate a single entry by KEY.
   Returns 0 if found and removed, -1 if not found.  */
static int
block_cache_invalidate(block_cache_t *cache, const char *key)
{
  pthread_rwlock_wrlock(&cache->lock);

  cache_entry_t *entry = hash_find(cache, key);
  if (!entry) {
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  lru_remove(cache, entry);
  hash_remove(cache, entry);
  cache_entry_free(entry);
  cache->count--;
  cache->stat_invalidations++;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* Remove a single entry by KEY (used for 2Q promotion).
   Returns 0 if found and removed, -1 if not found.  */
static int
block_cache_remove(block_cache_t *cache, const char *key)
{
  pthread_rwlock_wrlock(&cache->lock);

  cache_entry_t *entry = hash_find(cache, key);
  if (!entry) {
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  lru_remove(cache, entry);
  hash_remove(cache, entry);
  cache_entry_free(entry);
  cache->count--;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* Invalidate all entries whose keys match the file PREFIX.
   Cache keys have format "filepath:offset", so a strict prefix match
   would incorrectly invalidate "file.dat.bak:0" when invalidating
   "file.dat".  This function requires that the character following
   PREFIX is ':', ensuring only blocks of the exact file are removed.
   Returns the number of entries invalidated.  */
static int
block_cache_invalidate_prefix(block_cache_t *cache, const char *prefix)
{
  int removed = 0;
  size_t prefix_len = strlen(prefix);

  pthread_rwlock_wrlock(&cache->lock);

  /* Walk the list and remove matching entries */
  cache_entry_t *cur = cache->lru_head;
  while (cur) {
    cache_entry_t *next = cur->lru_next;
    /* Match "<prefix>:..." only -- the colon separator is required so
       that "file.dat" does not match "file.dat.bak:0".  */
    if (strncmp(cur->key, prefix, prefix_len) == 0 &&
        cur->key[prefix_len] == ':') {
      lru_remove(cache, cur);
      hash_remove(cache, cur);
      cache_entry_free(cur);
      cache->count--;
      cache->stat_invalidations++;
      removed++;
    }
    cur = next;
  }

  pthread_rwlock_unlock(&cache->lock);
  return removed;
}

/* ---- Metadata cache internal helpers ---- */

/* Create and initialize a metadata cache.  */
static metadata_cache_t *
metadata_cache_create(size_t capacity, size_t hash_size, int ttl)
{
  metadata_cache_t *cache = calloc(1, sizeof(metadata_cache_t));
  if (!cache)
    return NULL;

  cache->buckets = calloc(hash_size, sizeof(metadata_entry_t *));
  if (!cache->buckets) {
    free(cache);
    return NULL;
  }

  cache->hash_size = hash_size;
  cache->capacity = capacity;
  cache->count = 0;
  cache->ttl = ttl;
  cache->lru_head = NULL;
  cache->lru_tail = NULL;
  cache->stat_hits = 0;
  cache->stat_misses = 0;
  cache->stat_evictions = 0;

  if (pthread_rwlock_init(&cache->lock, NULL) != 0) {
    free(cache->buckets);
    free(cache);
    return NULL;
  }

  return cache;
}

/* Free a single metadata entry.  */
static void
metadata_entry_free(metadata_entry_t *entry)
{
  if (!entry)
    return;
  free(entry->filepath);
  free(entry);
}

/* Remove ENTRY from the metadata LRU list.  */
static void
meta_lru_remove(metadata_cache_t *cache, metadata_entry_t *entry)
{
  if (entry->lru_prev)
    entry->lru_prev->lru_next = entry->lru_next;
  else
    cache->lru_head = entry->lru_next;

  if (entry->lru_next)
    entry->lru_next->lru_prev = entry->lru_prev;
  else
    cache->lru_tail = entry->lru_prev;

  entry->lru_prev = NULL;
  entry->lru_next = NULL;
}

/* Move ENTRY to the head of the metadata LRU list.  */
static void
meta_lru_move_to_head(metadata_cache_t *cache, metadata_entry_t *entry)
{
  if (cache->lru_head == entry)
    return;

  meta_lru_remove(cache, entry);

  entry->lru_prev = NULL;
  entry->lru_next = cache->lru_head;
  if (cache->lru_head)
    cache->lru_head->lru_prev = entry;
  cache->lru_head = entry;

  if (!cache->lru_tail)
    cache->lru_tail = entry;
}

/* Insert ENTRY at the head of the metadata LRU list.  */
static void
meta_lru_push_front(metadata_cache_t *cache, metadata_entry_t *entry)
{
  entry->lru_prev = NULL;
  entry->lru_next = cache->lru_head;
  if (cache->lru_head)
    cache->lru_head->lru_prev = entry;
  cache->lru_head = entry;

  if (!cache->lru_tail)
    cache->lru_tail = entry;
}

/* Find a metadata entry by filepath in the hash table.  */
static metadata_entry_t *
meta_hash_find(metadata_cache_t *cache, const char *filepath)
{
  size_t idx = hash_djb2(filepath, cache->hash_size);
  metadata_entry_t *cur = cache->buckets[idx];

  while (cur) {
    if (strcmp(cur->filepath, filepath) == 0)
      return cur;
    cur = cur->hash_next;
  }
  return NULL;
}

/* Insert a metadata entry into the hash table.  */
static void
meta_hash_insert(metadata_cache_t *cache, metadata_entry_t *entry)
{
  size_t idx = hash_djb2(entry->filepath, cache->hash_size);
  entry->hash_next = cache->buckets[idx];
  cache->buckets[idx] = entry;
}

/* Remove a metadata entry from the hash table.  */
static void
meta_hash_remove(metadata_cache_t *cache, metadata_entry_t *entry)
{
  size_t idx = hash_djb2(entry->filepath, cache->hash_size);
  metadata_entry_t *prev = NULL;
  metadata_entry_t *cur = cache->buckets[idx];

  while (cur) {
    if (cur == entry) {
      if (prev)
        prev->hash_next = cur->hash_next;
      else
        cache->buckets[idx] = cur->hash_next;
      cur->hash_next = NULL;
      return;
    }
    prev = cur;
    cur = cur->hash_next;
  }
}

/* Evict the LRU metadata entry.  */
static void
metadata_cache_evict_lru(metadata_cache_t *cache)
{
  metadata_entry_t *victim = cache->lru_tail;
  if (!victim)
    return;

  log_all(LOG_DEBUG, "Metadata cache evicting LRU: %s", victim->filepath);

  meta_lru_remove(cache, victim);
  meta_hash_remove(cache, victim);
  metadata_entry_free(victim);
  cache->count--;
  cache->stat_evictions++;
}

/* Destroy a metadata cache and all its entries.  */
static void
metadata_cache_destroy(metadata_cache_t *cache)
{
  if (!cache)
    return;

  metadata_entry_t *cur = cache->lru_head;
  while (cur) {
    metadata_entry_t *next = cur->lru_next;
    metadata_entry_free(cur);
    cur = next;
  }

  pthread_rwlock_destroy(&cache->lock);
  free(cache->buckets);
  free(cache);
}

/* Check if a metadata entry has expired.  */
static int
meta_entry_expired(metadata_cache_t *cache, metadata_entry_t *entry)
{
  if (cache->ttl <= 0)
    return 0;
  return (time(NULL) - entry->cached_at) > cache->ttl;
}

/* ---- Sync manager internal helpers ---- */

/* Initialize the synchronization manager.  */
static void
sync_manager_init(sync_manager_t *sync)
{
  memset(sync, 0, sizeof(sync_manager_t));
  sync->global_version = 1;

  pthread_mutex_init(&sync->lock, NULL);

  for (int i = 0; i < CACHE_MAX_CLIENTS; i++) {
    sync->sessions[i].client_id = -1;
    sync->sessions[i].active = 0;
    sync->sessions[i].watch_count = 0;
    sync->sessions[i].dirty_count = 0;
    pthread_mutex_init(&sync->sessions[i].lock, NULL);
  }
}

/* Destroy the synchronization manager.  */
static void
sync_manager_destroy(sync_manager_t *sync)
{
  for (int i = 0; i < CACHE_MAX_CLIENTS; i++) {
    if (sync->sessions[i].active) {
      for (int j = 0; j < sync->sessions[i].watch_count; j++)
        free(sync->sessions[i].watched_files[j]);
      sync->sessions[i].active = 0;
    }
    pthread_mutex_destroy(&sync->sessions[i].lock);
  }
  pthread_mutex_destroy(&sync->lock);
}

/* ---- Cache manager public API ---- */

int
cache_manager_init(cache_manager_t *mgr, size_t a1_capacity,
                   size_t am_capacity, size_t meta_capacity,
                   size_t block_size, int ttl)
{
  if (!mgr)
    return -1;

  memset(mgr, 0, sizeof(cache_manager_t));

  /* Determine hash table size as ~capacity/4, minimum 16 */
  size_t a1_hash = a1_capacity / 4;
  if (a1_hash < 16) a1_hash = 16;
  size_t am_hash = am_capacity / 4;
  if (am_hash < 16) am_hash = 16;
  size_t meta_hash = meta_capacity / 4;
  if (meta_hash < 16) meta_hash = 16;

  mgr->levels[CACHE_LEVEL_A1] =
      block_cache_create(a1_capacity, a1_hash, block_size, ttl, 0);
  if (!mgr->levels[CACHE_LEVEL_A1]) {
    log_all(LOG_ERROR, "Failed to create A1 cache");
    return -1;
  }

  mgr->levels[CACHE_LEVEL_AM] =
      block_cache_create(am_capacity, am_hash, block_size, ttl, 1);
  if (!mgr->levels[CACHE_LEVEL_AM]) {
    log_all(LOG_ERROR, "Failed to create Am cache");
    block_cache_destroy(mgr->levels[CACHE_LEVEL_A1]);
    return -1;
  }

  mgr->meta = metadata_cache_create(meta_capacity, meta_hash, ttl);
  if (!mgr->meta) {
    log_all(LOG_ERROR, "Failed to create metadata cache");
    block_cache_destroy(mgr->levels[CACHE_LEVEL_A1]);
    block_cache_destroy(mgr->levels[CACHE_LEVEL_AM]);
    return -1;
  }

  /* Initialize synchronization manager */
  sync_manager_init(&mgr->sync);

  mgr->enabled = 1;

  log_all(LOG_INFO,
          "Cache initialized: A1=%zu entries, Am=%zu entries, "
          "meta=%zu entries, block_size=%zu, TTL=%d s",
          a1_capacity, am_capacity, meta_capacity, block_size, ttl);

  return 0;
}

void
cache_manager_destroy(cache_manager_t *mgr)
{
  if (!mgr)
    return;

  cache_print_stats(mgr);

  sync_manager_destroy(&mgr->sync);
  block_cache_destroy(mgr->levels[CACHE_LEVEL_A1]);
  block_cache_destroy(mgr->levels[CACHE_LEVEL_AM]);
  metadata_cache_destroy(mgr->meta);

  mgr->levels[CACHE_LEVEL_A1] = NULL;
  mgr->levels[CACHE_LEVEL_AM] = NULL;
  mgr->meta = NULL;
  mgr->enabled = 0;

  log_all(LOG_INFO, "Cache destroyed");
}

int
cache_get(cache_manager_t *mgr, cache_level_t level, const char *key,
          unsigned char *buf, size_t *size)
{
  if (!mgr || !mgr->enabled || level >= CACHE_LEVEL_COUNT)
    return -1;

  return block_cache_get(mgr->levels[level], key, buf, size);
}

int
cache_put(cache_manager_t *mgr, cache_level_t level, const char *key,
          const unsigned char *data, size_t size)
{
  if (!mgr || !mgr->enabled || level >= CACHE_LEVEL_COUNT)
    return -1;

  return block_cache_put(mgr->levels[level], key, data, size);
}

int
cache_invalidate(cache_manager_t *mgr, cache_level_t level, const char *key)
{
  if (!mgr || !mgr->enabled || level >= CACHE_LEVEL_COUNT)
    return -1;

  return block_cache_invalidate(mgr->levels[level], key);
}

int
cache_invalidate_file(cache_manager_t *mgr, const char *filepath)
{
  if (!mgr || !mgr->enabled)
    return -1;

  int total = 0;
  total += block_cache_invalidate_prefix(mgr->levels[CACHE_LEVEL_A1],
                                         filepath);
  total += block_cache_invalidate_prefix(mgr->levels[CACHE_LEVEL_AM],
                                         filepath);

  /* Also invalidate metadata */
  cache_invalidate_metadata(mgr, filepath);

  if (total > 0)
    log_all(LOG_DEBUG, "Invalidated %d cache entries for: %s", total,
            filepath);

  return total;
}

/* ---- 2Q cache operations ---- */

int
cache_get_2q(cache_manager_t *mgr, const char *key, unsigned char *buf,
             size_t *size)
{
  if (!mgr || !mgr->enabled)
    return -1;

  /* Try Am first (protected LRU) -- block_cache_get locks Am internally */
  if (block_cache_get(mgr->levels[CACHE_LEVEL_AM], key, buf, size) == 0)
    return 0;

  /* Try A1 (probationary FIFO) under explicit write lock so we can
     manipulate hash and list state directly without nested locking.  */
  block_cache_t *a1 = mgr->levels[CACHE_LEVEL_A1];
  pthread_rwlock_wrlock(&a1->lock);

  cache_entry_t *src = hash_find(a1, key);
  if (!src || src->state == CACHE_ENTRY_INVALID ||
      entry_expired(a1, src)) {
    a1->stat_misses++;
    pthread_rwlock_unlock(&a1->lock);
    return -1;
  }

  /* Capture state from A1 before removing it */
  uint64_t saved_version = src->version;
  cache_entry_state_t saved_state = src->state;
  memcpy(buf, src->data, src->data_size);
  *size = src->data_size;
  a1->stat_hits++;

  /* Inline remove from A1 (we already hold the lock) */
  lru_remove(a1, src);
  hash_remove(a1, src);
  cache_entry_free(src);
  a1->count--;

  pthread_rwlock_unlock(&a1->lock);

  /* Insert into Am via public block_cache_put (which locks Am itself) */
  block_cache_t *am = mgr->levels[CACHE_LEVEL_AM];
  if (block_cache_put(am, key, buf, *size) == 0) {
    /* Patch the version/state to preserve history under Am's lock */
    pthread_rwlock_wrlock(&am->lock);
    cache_entry_t *promoted = hash_find(am, key);
    if (promoted) {
      promoted->version = saved_version;
      promoted->state = saved_state;
    }
    pthread_rwlock_unlock(&am->lock);
  }
  return 0;
}

int
cache_remove(cache_manager_t *mgr, cache_level_t level, const char *key)
{
  if (!mgr || !mgr->enabled || level >= CACHE_LEVEL_COUNT || !key)
    return -1;

  return block_cache_invalidate(mgr->levels[level], key);
}

int
cache_put_partial(cache_manager_t *mgr, const char *key, size_t inner_offset,
                  const unsigned char *data, size_t length)
{
  if (!mgr || !mgr->enabled || !key || !data)
    return -1;

  /* Try Am first under its own write lock */
  block_cache_t *am = mgr->levels[CACHE_LEVEL_AM];
  pthread_rwlock_wrlock(&am->lock);
  cache_entry_t *entry = hash_find(am, key);
  if (entry) {
    if (inner_offset + length > entry->data_size) {
      size_t new_size = inner_offset + length;
      unsigned char *new_buf = realloc(entry->data, new_size);
      if (!new_buf) {
        pthread_rwlock_unlock(&am->lock);
        return -1;
      }
      if (inner_offset > entry->data_size)
        memset(new_buf + entry->data_size, 0,
               inner_offset - entry->data_size);
      entry->data = new_buf;
      entry->data_size = new_size;
    }
    memcpy(entry->data + inner_offset, data, length);
    entry->state = CACHE_ENTRY_DIRTY;
    entry->last_modify = time(NULL);
    entry->version++;
    pthread_rwlock_unlock(&am->lock);
    return 0;
  }
  pthread_rwlock_unlock(&am->lock);

  /* Then A1 under its write lock */
  block_cache_t *a1 = mgr->levels[CACHE_LEVEL_A1];
  pthread_rwlock_wrlock(&a1->lock);
  entry = hash_find(a1, key);
  if (entry) {
    if (inner_offset + length > entry->data_size) {
      size_t new_size = inner_offset + length;
      unsigned char *new_buf = realloc(entry->data, new_size);
      if (!new_buf) {
        pthread_rwlock_unlock(&a1->lock);
        return -1;
      }
      if (inner_offset > entry->data_size)
        memset(new_buf + entry->data_size, 0,
               inner_offset - entry->data_size);
      entry->data = new_buf;
      entry->data_size = new_size;
    }
    memcpy(entry->data + inner_offset, data, length);
    entry->state = CACHE_ENTRY_DIRTY;
    entry->last_modify = time(NULL);
    entry->version++;
    pthread_rwlock_unlock(&a1->lock);
    return 0;
  }
  pthread_rwlock_unlock(&a1->lock);

  /* Not found -- create a new full-size block in A1, zero-filled */
  size_t block_size = a1->block_size;
  size_t alloc_size = inner_offset + length;
  if (alloc_size < block_size)
    alloc_size = block_size;

  unsigned char *buf = calloc(1, alloc_size);
  if (!buf)
    return -1;

  memcpy(buf + inner_offset, data, length);

  /* Insert into A1 as a new entry (block_cache_put locks internally) */
  int ret = block_cache_put(a1, key, buf, alloc_size);
  free(buf);

  if (ret == 0) {
    /* Mark the newly inserted entry as dirty under A1's lock */
    pthread_rwlock_wrlock(&a1->lock);
    cache_entry_t *new_entry = hash_find(a1, key);
    if (new_entry)
      new_entry->state = CACHE_ENTRY_DIRTY;
    pthread_rwlock_unlock(&a1->lock);
  }

  return ret;
}

/* ---- Metadata cache operations ---- */

int
cache_get_metadata(cache_manager_t *mgr, const char *filepath,
                   metadata_entry_t *meta)
{
  if (!mgr || !mgr->enabled || !mgr->meta)
    return -1;

  metadata_cache_t *cache = mgr->meta;

  pthread_rwlock_wrlock(&cache->lock);

  metadata_entry_t *entry = meta_hash_find(cache, filepath);
  if (!entry) {
    cache->stat_misses++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Check TTL */
  if (meta_entry_expired(cache, entry)) {
    log_all(LOG_DEBUG, "Metadata expired: %s", filepath);
    meta_lru_remove(cache, entry);
    meta_hash_remove(cache, entry);
    metadata_entry_free(entry);
    cache->count--;
    cache->stat_misses++;
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  /* Copy metadata out */
  meta->file_size = entry->file_size;
  meta->permissions = entry->permissions;
  meta->owner = entry->owner;
  meta->group = entry->group;
  meta->mtime = entry->mtime;
  meta->cached_at = entry->cached_at;
  meta->version = entry->version;
  /* filepath is not copied -- caller manages it */

  meta_lru_move_to_head(cache, entry);
  cache->stat_hits++;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

int
cache_put_metadata(cache_manager_t *mgr, const char *filepath,
                   const metadata_entry_t *meta)
{
  if (!mgr || !mgr->enabled || !mgr->meta)
    return -1;

  metadata_cache_t *cache = mgr->meta;

  pthread_rwlock_wrlock(&cache->lock);

  /* Check for existing entry */
  metadata_entry_t *existing = meta_hash_find(cache, filepath);
  if (existing) {
    existing->file_size = meta->file_size;
    existing->permissions = meta->permissions;
    existing->owner = meta->owner;
    existing->group = meta->group;
    existing->mtime = meta->mtime;
    existing->cached_at = time(NULL);
    existing->version++;
    meta_lru_move_to_head(cache, existing);
    pthread_rwlock_unlock(&cache->lock);
    return 0;
  }

  /* Evict if at capacity */
  while (cache->count >= cache->capacity)
    metadata_cache_evict_lru(cache);

  /* Create new entry */
  metadata_entry_t *entry = calloc(1, sizeof(metadata_entry_t));
  if (!entry) {
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  entry->filepath = strdup(filepath);
  if (!entry->filepath) {
    free(entry);
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  entry->file_size = meta->file_size;
  entry->permissions = meta->permissions;
  entry->owner = meta->owner;
  entry->group = meta->group;
  entry->mtime = meta->mtime;
  entry->cached_at = time(NULL);
  entry->version = 1;

  meta_hash_insert(cache, entry);
  meta_lru_push_front(cache, entry);
  cache->count++;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

int
cache_invalidate_metadata(cache_manager_t *mgr, const char *filepath)
{
  if (!mgr || !mgr->enabled || !mgr->meta)
    return -1;

  metadata_cache_t *cache = mgr->meta;

  pthread_rwlock_wrlock(&cache->lock);

  metadata_entry_t *entry = meta_hash_find(cache, filepath);
  if (!entry) {
    pthread_rwlock_unlock(&cache->lock);
    return -1;
  }

  meta_lru_remove(cache, entry);
  meta_hash_remove(cache, entry);
  metadata_entry_free(entry);
  cache->count--;

  pthread_rwlock_unlock(&cache->lock);
  return 0;
}

/* ---- Client synchronization ---- */

int
cache_sync_register_client(cache_manager_t *mgr)
{
  if (!mgr)
    return -1;

  sync_manager_t *sync = &mgr->sync;

  pthread_mutex_lock(&sync->lock);

  /* Find a free session slot */
  int slot = -1;
  for (int i = 0; i < CACHE_MAX_CLIENTS; i++) {
    if (!sync->sessions[i].active) {
      slot = i;
      break;
    }
  }

  if (slot < 0) {
    log_all(LOG_ERROR, "Max client sessions reached (%d)", CACHE_MAX_CLIENTS);
    pthread_mutex_unlock(&sync->lock);
    return -1;
  }

  client_session_t *session = &sync->sessions[slot];
  session->client_id = slot;
  session->active = 1;
  session->watch_count = 0;
  session->dirty_count = 0;
  sync->active_count++;

  log_all(LOG_INFO, "Client session registered: id=%d (active=%d)",
          slot, sync->active_count);
  pthread_mutex_unlock(&sync->lock);
  return slot;
}

void
cache_sync_unregister_client(cache_manager_t *mgr, int client_id)
{
  if (!mgr || client_id < 0 || client_id >= CACHE_MAX_CLIENTS)
    return;

  sync_manager_t *sync = &mgr->sync;

  pthread_mutex_lock(&sync->lock);

  client_session_t *session = &sync->sessions[client_id];
  if (!session->active) {
    pthread_mutex_unlock(&sync->lock);
    return;
  }

  /* Free tracked file paths */
  for (int i = 0; i < session->watch_count; i++) {
    free(session->watched_files[i]);
    session->watched_files[i] = NULL;
  }
  session->watch_count = 0;
  session->active = 0;
  session->client_id = -1;
  session->dirty_count = 0;
  sync->active_count--;

  log_all(LOG_INFO, "Client session unregistered: id=%d (active=%d)",
          client_id, sync->active_count);
  pthread_mutex_unlock(&sync->lock);
}

int
cache_sync_watch_file(cache_manager_t *mgr, int client_id,
                      const char *filepath, uint64_t version)
{
  if (!mgr || client_id < 0 || client_id >= CACHE_MAX_CLIENTS || !filepath)
    return -1;

  client_session_t *session = &mgr->sync.sessions[client_id];

  pthread_mutex_lock(&session->lock);

  if (!session->active) {
    pthread_mutex_unlock(&session->lock);
    return -1;
  }

  /* Check if already tracking this file.
     A version of 0 means "no specific version known" (e.g. the caller
     just wants to subscribe).  In that case keep the existing tracked
     version intact instead of overwriting it.  Otherwise update
     to the newer of the two values so that callers cannot accidentally
     downgrade a client's known version.  */
  for (int i = 0; i < session->watch_count; i++) {
    if (session->watched_files[i] &&
        strcmp(session->watched_files[i], filepath) == 0) {
      if (version != 0 && version > session->file_versions[i])
        session->file_versions[i] = version;
      pthread_mutex_unlock(&session->lock);
      return 0;
    }
  }

  /* Add new file to tracking list */
  if (session->watch_count >= CACHE_MAX_CLIENT_FILES) {
    log_all(LOG_WARNING, "Client %d: max tracked files reached", client_id);
    pthread_mutex_unlock(&session->lock);
    return -1;
  }

  int idx = session->watch_count;
  session->watched_files[idx] = strdup(filepath);
  if (!session->watched_files[idx]) {
    pthread_mutex_unlock(&session->lock);
    return -1;
  }
  session->file_versions[idx] = version;
  session->watch_count++;

  pthread_mutex_unlock(&session->lock);
  return 0;
}

int
cache_sync_notify_write(cache_manager_t *mgr, int writer_client_id,
                        const char *filepath)
{
  if (!mgr || !filepath)
    return 0;

  sync_manager_t *sync = &mgr->sync;
  int notified = 0;

  pthread_mutex_lock(&sync->lock);
  sync->global_version++;
  uint64_t new_version = sync->global_version;
  pthread_mutex_unlock(&sync->lock);

  /* Notify all other active clients that have this file cached */
  for (int i = 0; i < CACHE_MAX_CLIENTS; i++) {
    if (i == writer_client_id)
      continue;

    client_session_t *session = &sync->sessions[i];

    pthread_mutex_lock(&session->lock);
    if (!session->active) {
      pthread_mutex_unlock(&session->lock);
      continue;
    }

    for (int j = 0; j < session->watch_count; j++) {
      if (session->watched_files[j] &&
          strcmp(session->watched_files[j], filepath) == 0) {
        /* Mark this client's copy as stale */
        session->file_versions[j] = 0; /* 0 = invalidated */
        session->dirty_count++;
        notified++;
        log_all(LOG_DEBUG,
                "Sync: notified client %d that '%s' changed (v=%lu)",
                i, filepath, (unsigned long)new_version);
        break;
      }
    }
    pthread_mutex_unlock(&session->lock);
  }

  if (notified > 0)
    log_all(LOG_INFO,
            "Sync: %d client(s) notified about write to '%s' by client %d",
            notified, filepath, writer_client_id);

  return notified;
}

int
cache_sync_check_file(cache_manager_t *mgr, int client_id)
{
  if (!mgr || client_id < 0 || client_id >= CACHE_MAX_CLIENTS)
    return 0;

  client_session_t *session = &mgr->sync.sessions[client_id];

  pthread_mutex_lock(&session->lock);
  if (!session->active) {
    pthread_mutex_unlock(&session->lock);
    return 0;
  }

  int dirty = session->dirty_count;
  session->dirty_count = 0; /* Reset after check */
  pthread_mutex_unlock(&session->lock);

  return dirty;
}

/* ---- Permission checking ---- */

int
cache_check_read_permission(cache_manager_t *mgr, const char *filepath,
                            uid_t uid, gid_t gid)
{
  if (!mgr || !mgr->enabled || !filepath)
    return -1;

  metadata_entry_t meta;
  if (cache_get_metadata(mgr, filepath, &meta) != 0)
    return -1; /* Metadata not cached, caller should check filesystem */

  /* Root always has access */
  if (uid == 0)
    return 1;

  /* Check owner permissions */
  if (uid == meta.owner) {
    if (meta.permissions & S_IRUSR)
      return 1;
    return 0;
  }

  /* Check group permissions */
  if (gid == meta.group) {
    if (meta.permissions & S_IRGRP)
      return 1;
    return 0;
  }

  /* Check other permissions */
  if (meta.permissions & S_IROTH)
    return 1;

  return 0;
}

int
cache_check_write_permission(cache_manager_t *mgr, const char *filepath,
                             uid_t uid, gid_t gid)
{
  if (!mgr || !mgr->enabled || !filepath)
    return -1;

  metadata_entry_t meta;
  if (cache_get_metadata(mgr, filepath, &meta) != 0)
    return -1; /* Metadata not cached */

  /* Root always has access */
  if (uid == 0)
    return 1;

  /* Check owner permissions */
  if (uid == meta.owner) {
    if (meta.permissions & S_IWUSR)
      return 1;
    log_all(LOG_WARNING,
            "Permission denied: uid=%d cannot write to '%s' (owner, mode=%04o)",
            uid, filepath, meta.permissions);
    return 0;
  }

  /* Check group permissions */
  if (gid == meta.group) {
    if (meta.permissions & S_IWGRP)
      return 1;
    log_all(LOG_WARNING,
            "Permission denied: gid=%d cannot write to '%s' (group, mode=%04o)",
            gid, filepath, meta.permissions);
    return 0;
  }

  /* Check other permissions */
  if (meta.permissions & S_IWOTH)
    return 1;

  log_all(LOG_WARNING,
          "Permission denied: uid=%d gid=%d cannot write to '%s' (mode=%04o)",
          uid, gid, filepath, meta.permissions);
  return 0;
}

/* ---- Conflict resolution ---- */

cache_conflict_t
cache_check_conflict(cache_manager_t *mgr, const char *key,
                     uint64_t client_version)
{
  if (!mgr || !mgr->enabled || !key)
    return CACHE_CONFLICT_NONE;

  uint64_t server_version = 0;
  int found = 0;

  /* Search Am first under read lock */
  block_cache_t *am = mgr->levels[CACHE_LEVEL_AM];
  pthread_rwlock_rdlock(&am->lock);
  cache_entry_t *entry = hash_find(am, key);
  if (entry) {
    server_version = entry->version;
    found = 1;
  }
  pthread_rwlock_unlock(&am->lock);

  if (!found) {
    block_cache_t *a1 = mgr->levels[CACHE_LEVEL_A1];
    pthread_rwlock_rdlock(&a1->lock);
    entry = hash_find(a1, key);
    if (entry) {
      server_version = entry->version;
      found = 1;
    }
    pthread_rwlock_unlock(&a1->lock);
  }

  if (!found) {
    /* Key not found in cache */
    return CACHE_CONFLICT_UNKNOWN;
  }

  if (client_version < server_version) {
    log_all(LOG_WARNING,
            "Conflict detected for '%s': client_v=%lu < server_v=%lu",
            key, (unsigned long)client_version,
            (unsigned long)server_version);
    return CACHE_CONFLICT_STALE;
  }

  return CACHE_CONFLICT_NONE;
}

/* ---- Statistics ---- */

void
cache_get_stats(cache_manager_t *mgr, cache_stats_t *stats)
{
  if (!mgr || !stats)
    return;

  memset(stats, 0, sizeof(cache_stats_t));

  if (mgr->levels[CACHE_LEVEL_A1]) {
    block_cache_t *a1 = mgr->levels[CACHE_LEVEL_A1];
    pthread_rwlock_rdlock(&a1->lock);
    stats->a1_hits = a1->stat_hits;
    stats->a1_misses = a1->stat_misses;
    stats->a1_evictions = a1->stat_evictions;
    stats->a1_invalidations = a1->stat_invalidations;
    stats->a1_count = a1->count;
    stats->a1_capacity = a1->capacity;
    pthread_rwlock_unlock(&a1->lock);
  }

  if (mgr->levels[CACHE_LEVEL_AM]) {
    block_cache_t *am = mgr->levels[CACHE_LEVEL_AM];
    pthread_rwlock_rdlock(&am->lock);
    stats->am_hits = am->stat_hits;
    stats->am_misses = am->stat_misses;
    stats->am_evictions = am->stat_evictions;
    stats->am_invalidations = am->stat_invalidations;
    stats->am_count = am->count;
    stats->am_capacity = am->capacity;
    pthread_rwlock_unlock(&am->lock);
  }

  if (mgr->meta) {
    metadata_cache_t *m = mgr->meta;
    pthread_rwlock_rdlock(&m->lock);
    stats->meta_hits = m->stat_hits;
    stats->meta_misses = m->stat_misses;
    stats->meta_evictions = m->stat_evictions;
    stats->meta_count = m->count;
    stats->meta_capacity = m->capacity;
    pthread_rwlock_unlock(&m->lock);
  }
}

void
cache_print_stats(cache_manager_t *mgr)
{
  if (!mgr)
    return;

  cache_stats_t stats;
  cache_get_stats(mgr, &stats);

  uint64_t a1_total = stats.a1_hits + stats.a1_misses;
  uint64_t am_total = stats.am_hits + stats.am_misses;
  uint64_t meta_total = stats.meta_hits + stats.meta_misses;

  log_all(LOG_INFO, "=== Cache Statistics ===");
  log_all(LOG_INFO,
          "A1 (FIFO):  %zu/%zu entries | hits=%lu misses=%lu "
          "rate=%.1f%% | evictions=%lu invalidations=%lu",
          stats.a1_count, stats.a1_capacity,
          (unsigned long)stats.a1_hits, (unsigned long)stats.a1_misses,
          a1_total > 0 ? (double)stats.a1_hits / a1_total * 100.0 : 0.0,
          (unsigned long)stats.a1_evictions,
          (unsigned long)stats.a1_invalidations);
  log_all(LOG_INFO,
          "Am (LRU):   %zu/%zu entries | hits=%lu misses=%lu "
          "rate=%.1f%% | evictions=%lu invalidations=%lu",
          stats.am_count, stats.am_capacity,
          (unsigned long)stats.am_hits, (unsigned long)stats.am_misses,
          am_total > 0 ? (double)stats.am_hits / am_total * 100.0 : 0.0,
          (unsigned long)stats.am_evictions,
          (unsigned long)stats.am_invalidations);
  log_all(LOG_INFO,
          "Meta:       %zu/%zu entries | hits=%lu misses=%lu "
          "rate=%.1f%% | evictions=%lu",
          stats.meta_count, stats.meta_capacity,
          (unsigned long)stats.meta_hits, (unsigned long)stats.meta_misses,
          meta_total > 0 ? (double)stats.meta_hits / meta_total * 100.0
                         : 0.0,
          (unsigned long)stats.meta_evictions);
  log_all(LOG_INFO, "========================");
}
