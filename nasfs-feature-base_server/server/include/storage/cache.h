/* server/include/storage/cache.h -- 2Q block cache interface
   Copyright (C) 2025 NASFS Authors

   This file is part of NASFS server.
   Declares data structures and functions for a 2Q (two-queue) block
   cache with metadata caching, designed for network-attached storage.

   A1 (probationary FIFO) admits newly fetched blocks.  Blocks that
   are accessed again while still in A1 are promoted to Am.
   Am (protected LRU) holds frequently accessed blocks and evicts in
   LRU order when full.  The default A1:Am ratio is 1:3.
   A separate metadata cache stores file attributes and permissions.  */

/* Ensure POSIX extensions are available (strdup, etc.).  */
#if !defined(_POSIX_C_SOURCE) || _POSIX_C_SOURCE < 200809L
#undef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#ifndef NASFS_CACHE_H
#define NASFS_CACHE_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>

/* Default cache parameters.  */
#define CACHE_DEFAULT_BLOCK_SIZE 4096
#define CACHE_DEFAULT_A1_CAPACITY 256
#define CACHE_DEFAULT_AM_CAPACITY 768
#define CACHE_DEFAULT_META_CAPACITY 256
#define CACHE_DEFAULT_HASH_BUCKETS 256
#define CACHE_DEFAULT_TTL 300 /* 5 minutes */

/* Cache levels for the 2Q block cache.  */
typedef enum {
  CACHE_LEVEL_A1 = 0, /* Probationary FIFO queue */
  CACHE_LEVEL_AM = 1, /* Protected LRU queue */
  CACHE_LEVEL_COUNT
} cache_level_t;

/* State of a single cache entry.  */
typedef enum {
  CACHE_ENTRY_INVALID = 0, /* Entry needs refresh or is empty */
  CACHE_ENTRY_VALID,       /* Entry contains valid data */
  CACHE_ENTRY_DIRTY        /* Entry modified locally, not yet synced */
} cache_entry_state_t;

/* A single block cache entry.
   Contains the cached data block along with metadata for LRU tracking,
   hash chaining, TTL, and versioning for conflict detection.  */
typedef struct cache_entry {
  char *key;                    /* Cache key: "filepath:offset" */
  unsigned char *data;          /* Block data */
  size_t data_size;             /* Actual data size in bytes */
  cache_entry_state_t state;    /* Entry state */
  time_t last_access;           /* Last access timestamp */
  time_t last_modify;           /* Last modification timestamp */
  uint64_t version;             /* Version for conflict detection */

  struct cache_entry *lru_prev; /* Previous entry in LRU list (toward MRU) */
  struct cache_entry *lru_next; /* Next entry in LRU list (toward LRU) */
  struct cache_entry *hash_next; /* Next entry in hash bucket chain */
} cache_entry_t;

/* A single metadata cache entry.
   Stores file attributes and permissions for quick access without
   querying the filesystem or network.  */
typedef struct metadata_entry {
  char *filepath;                  /* Absolute file path */
  size_t file_size;                /* File size in bytes */
  mode_t permissions;              /* POSIX file permissions */
  uid_t owner;                     /* File owner UID */
  gid_t group;                     /* File group GID */
  time_t mtime;                    /* Last modification time on origin */
  time_t cached_at;                /* When this entry was cached */
  uint64_t version;                /* Version for conflict detection */

  struct metadata_entry *lru_prev; /* Previous in LRU list */
  struct metadata_entry *lru_next; /* Next in LRU list */
  struct metadata_entry *hash_next; /* Next in hash bucket chain */
} metadata_entry_t;

/* A single-level block cache using LRU eviction.
   Implemented as a hash table (for O(1) lookup) combined with a
   doubly-linked list (for LRU ordering).  */
typedef struct {
  cache_entry_t **buckets; /* Hash table buckets array */
  size_t hash_size;        /* Number of hash buckets */
  cache_entry_t *lru_head; /* Most Recently Used end */
  cache_entry_t *lru_tail; /* Least Recently Used end */
  size_t capacity;         /* Maximum number of entries */
  size_t count;            /* Current number of entries */
  size_t block_size;       /* Block size for data alignment */
  int ttl;                 /* Time-to-live in seconds, 0 = no expiry */
  int is_lru;              /* 1 = LRU (Am), 0 = FIFO (A1) */

  pthread_rwlock_t lock;   /* Reader/writer lock for thread safety */

  /* Statistics counters.  */
  uint64_t stat_hits;
  uint64_t stat_misses;
  uint64_t stat_evictions;
  uint64_t stat_invalidations;
} block_cache_t;

/* Metadata cache using LRU eviction.
   Same hash+LRU structure as block_cache_t but stores file metadata.  */
typedef struct {
  metadata_entry_t **buckets; /* Hash table buckets array */
  size_t hash_size;           /* Number of hash buckets */
  metadata_entry_t *lru_head; /* Most Recently Used end */
  metadata_entry_t *lru_tail; /* Least Recently Used end */
  size_t capacity;            /* Maximum number of entries */
  size_t count;               /* Current number of entries */
  int ttl;                    /* Time-to-live in seconds */

  pthread_rwlock_t lock;      /* Reader/writer lock for thread safety */

  uint64_t stat_hits;
  uint64_t stat_misses;
  uint64_t stat_evictions;
} metadata_cache_t;

/* Maximum number of simultaneous client sessions.  */
#define CACHE_MAX_CLIENTS 64

/* Maximum number of files a single client can track.  */
#define CACHE_MAX_CLIENT_FILES 256

/* Result codes for conflict resolution.  */
typedef enum {
  CACHE_CONFLICT_NONE = 0,    /* No conflict detected */
  CACHE_CONFLICT_STALE,       /* Client has stale data */
  CACHE_CONFLICT_UNKNOWN      /* Key not found in cache */
} cache_conflict_t;

/* Per-client session for cache synchronization.
   Tracks which files a client has cached so the server can
   send invalidation notifications on write.  */
typedef struct {
  int client_id;                               /* Unique client identifier */
  int active;                                  /* 1 if session is active */
  char *watched_files[CACHE_MAX_CLIENT_FILES]; /* Files this client watches */
  uint64_t file_versions[CACHE_MAX_CLIENT_FILES]; /* Versions client has */
  int watch_count;                             /* Count of watched files */
  int dirty_count;                             /* Files invalidated since last check */
  pthread_mutex_t lock;                        /* Protects session state */
} client_session_t;

/* Synchronization manager for multi-client cache invalidation.
   Coordinates cache state across multiple connected clients.
   When one client writes a file, all other clients with that file
   cached are notified (their entries are marked dirty).  */
typedef struct {
  client_session_t sessions[CACHE_MAX_CLIENTS]; /* Client sessions */
  int active_count;                             /* Number of active clients */
  uint64_t global_version;                      /* Monotonic global version counter */
  pthread_mutex_t lock;                         /* Protects sync manager state */
} sync_manager_t;

/* 2Q cache manager.
   Owns and coordinates A1, Am block caches and the metadata cache.
   Provides the top-level API for all cache operations.  */
typedef struct {
  block_cache_t *levels[CACHE_LEVEL_COUNT]; /* A1 and Am block caches */
  metadata_cache_t *meta;                   /* Metadata cache */
  sync_manager_t sync;                      /* Multi-client synchronization */
  int enabled;                              /* 1 if caching is active */
} cache_manager_t;

/* Aggregated cache statistics for reporting.  */
typedef struct {
  uint64_t a1_hits;
  uint64_t a1_misses;
  uint64_t a1_evictions;
  uint64_t a1_invalidations;
  size_t a1_count;
  size_t a1_capacity;

  uint64_t am_hits;
  uint64_t am_misses;
  uint64_t am_evictions;
  uint64_t am_invalidations;
  size_t am_count;
  size_t am_capacity;

  uint64_t meta_hits;
  uint64_t meta_misses;
  uint64_t meta_evictions;
  size_t meta_count;
  size_t meta_capacity;
} cache_stats_t;

/* ---- Cache manager lifecycle ---- */

/* Initialize the cache manager with the given parameters.
   Creates A1, Am block caches and a metadata cache.
   Returns 0 on success, -1 on failure.  */
int cache_manager_init(cache_manager_t *mgr, size_t a1_capacity,
                       size_t am_capacity, size_t meta_capacity,
                       size_t block_size, int ttl);

/* Destroy the cache manager and free all resources.  */
void cache_manager_destroy(cache_manager_t *mgr);

/* ---- Block cache operations ---- */

/* Look up a block in the cache at the given LEVEL.
   KEY is the cache key (typically "filepath:offset").
   On hit, copies data into BUF and sets *SIZE to the number of bytes.
   Returns 0 on hit, -1 on miss or error.  */
int cache_get(cache_manager_t *mgr, cache_level_t level, const char *key,
              unsigned char *buf, size_t *size);

/* 2Q lookup: search Am (protected) first, then A1 (probationary).
   On A1 hit the entry is promoted to Am.
   KEY is the cache key, data is copied into BUF, *SIZE receives
   the number of bytes.
   Returns 0 on hit, -1 on miss.  */
int cache_get_2q(cache_manager_t *mgr, const char *key,
                 unsigned char *buf, size_t *size);

/* Insert or update a block in the cache at the given LEVEL.
   KEY is the cache key, DATA points to the block data of SIZE bytes.
   Evicts the LRU entry if the cache is full.
   Returns 0 on success, -1 on failure.  */
int cache_put(cache_manager_t *mgr, cache_level_t level, const char *key,
              const unsigned char *data, size_t size);

/* Partial block write for pwrite merging.
   Merges DATA of LENGTH bytes at INNER_OFFSET within the cached
   block identified by KEY.  If the block is not yet cached, the
   caller must fetch it first.
   Returns 0 on success, -1 on failure.  */
int cache_put_partial(cache_manager_t *mgr, const char *key,
                      size_t inner_offset, const unsigned char *data,
                      size_t length);

/* Invalidate a single cache entry by KEY at the given LEVEL.
   Returns 0 if entry was found and removed, -1 if not found.  */
int cache_invalidate(cache_manager_t *mgr, cache_level_t level,
                     const char *key);

/* Invalidate all cache entries (both A1 and Am) whose keys start
   with FILEPATH.  Used when a file is modified or deleted.
   Returns the number of entries invalidated.  */
int cache_invalidate_file(cache_manager_t *mgr, const char *filepath);

/* Remove a single cache entry by KEY from the given LEVEL.
   Returns 0 if the entry was found and removed, -1 if not found.  */
int cache_remove(cache_manager_t *mgr, cache_level_t level,
                 const char *key);

/* ---- Metadata cache operations ---- */

/* Look up metadata for FILEPATH.
   On hit, fills in *META with the cached metadata.
   Returns 0 on hit, -1 on miss or error.  */
int cache_get_metadata(cache_manager_t *mgr, const char *filepath,
                       metadata_entry_t *meta);

/* Insert or update metadata for FILEPATH.
   Returns 0 on success, -1 on failure.  */
int cache_put_metadata(cache_manager_t *mgr, const char *filepath,
                       const metadata_entry_t *meta);

/* Invalidate the metadata cache entry for FILEPATH.
   Returns 0 if found and removed, -1 if not found.  */
int cache_invalidate_metadata(cache_manager_t *mgr, const char *filepath);

/* ---- Client synchronization ---- */

/* Register a new client session with the cache manager.
   Returns a non-negative client_id on success, -1 on failure.  */
int cache_sync_register_client(cache_manager_t *mgr);

/* Unregister a client session, freeing its tracking resources.  */
void cache_sync_unregister_client(cache_manager_t *mgr, int client_id);

/* Record that a client is watching a file (for invalidation purposes).  */
int cache_sync_watch_file(cache_manager_t *mgr, int client_id,
                          const char *filepath, uint64_t version);

/* Notify all clients (except the writer) that a file has been modified.
   Returns the number of clients notified.  */
int cache_sync_notify_write(cache_manager_t *mgr, int writer_client_id,
                            const char *filepath);

/* Check if a client has any pending invalidations.
   Returns the number of dirty files.  */
int cache_sync_check_file(cache_manager_t *mgr, int client_id);

/* ---- Permission checking ---- */

/* Check if the given UID/GID has read permission for FILEPATH
   using cached metadata.  Returns 1 if allowed, 0 if denied,
   -1 if metadata is not cached (caller should check filesystem).  */
int cache_check_read_permission(cache_manager_t *mgr, const char *filepath,
                                uid_t uid, gid_t gid);

/* Check if the given UID/GID has write permission for FILEPATH
   using cached metadata.  Returns 1 if allowed, 0 if denied,
   -1 if metadata is not cached.  */
int cache_check_write_permission(cache_manager_t *mgr, const char *filepath,
                                 uid_t uid, gid_t gid);

/* ---- Conflict resolution ---- */

/* Check for write conflicts using version comparison.
   CLIENT_VERSION is the version the client last read.
   Returns CACHE_CONFLICT_NONE if safe to write,
   CACHE_CONFLICT_STALE if server has a newer version,
   CACHE_CONFLICT_UNKNOWN if the key is not cached.  */
cache_conflict_t cache_check_conflict(cache_manager_t *mgr, const char *key,
                                      uint64_t client_version);

/* ---- Statistics ---- */

/* Collect aggregated statistics from all cache levels.  */
void cache_get_stats(cache_manager_t *mgr, cache_stats_t *stats);

/* Print cache statistics to the log (LOG_INFO level).  */
void cache_print_stats(cache_manager_t *mgr);

#endif /* NASFS_CACHE_H */
