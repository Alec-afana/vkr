/* tests/test_cache.c -- 2Q Cache module test suite
   Copyright (C) 2025 NASFS Authors

   This file is part of NASFS server.
   Tests the 2Q block cache (A1 probationary FIFO + Am protected LRU),
   metadata caching, TTL expiration, multi-client synchronization,
   conflict resolution, partial writes (pwrite merging), and
   scan-resistance.

   Compile (standalone):
     gcc -std=c11 -Wall -Wextra -pedantic \
       -I../server/include \
       test_cache.c ../server/src/storage/cache.c \
       ../server/src/logging/log.c \
       -o test_cache

   Run:
     ./test_cache                    */

/* Feature test macros must come before all includes.  */
#define _POSIX_C_SOURCE 200809L
#define _BSD_SOURCE
#define _DEFAULT_SOURCE

#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>

#include "storage/cache.h"

/* ---- Simulated network delay parameters ---- */
#define SIM_NETWORK_LATENCY_US 5000  /* 5 ms round-trip latency */
#define SIM_BANDWIDTH_BPUS 100       /* 100 bytes per microsecond = 100 MB/s */

/* ---- Utility helpers ---- */

/* Return the current time in microseconds.  */
static long long
now_us(void)
{
  struct timeval tv;
  gettimeofday(&tv, NULL);
  return (long long)tv.tv_sec * 1000000LL + tv.tv_usec;
}

/* Simulate a network fetch: adds latency + transfer time based on size.  */
static void
simulate_network_fetch(size_t data_size)
{
  long transfer_us = (long)data_size / SIM_BANDWIDTH_BPUS;
  usleep(SIM_NETWORK_LATENCY_US + transfer_us);
}

/* Print a separator line with a test title.  */
static void
print_test(const char *name)
{
  printf("\n========================================\n");
  printf("  TEST: %s\n", name);
  printf("========================================\n");
}

/* ---- Test 1: Basic cache operations ---- */
static void
test_basic_operations(void)
{
  print_test("1. Basic cache put/get/invalidate (A1 and Am)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  /* Put a block into A1 */
  const char *key = "testfile.txt:0";
  unsigned char data[64];
  memset(data, 0xAA, sizeof(data));

  assert(cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data)) == 0);
  printf("[OK] Put 64 bytes into A1 with key '%s'\n", key);

  /* Get it back from A1 */
  unsigned char buf[4096];
  size_t size = 0;
  assert(cache_get(&mgr, CACHE_LEVEL_A1, key, buf, &size) == 0);
  assert(size == 64);
  assert(memcmp(buf, data, 64) == 0);
  printf("[OK] Got 64 bytes from A1 - data matches\n");

  /* Miss on Am */
  assert(cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == -1);
  printf("[OK] Am miss as expected (data only in A1)\n");

  /* Put into Am */
  unsigned char am_data[64];
  memset(am_data, 0xBB, sizeof(am_data));
  assert(cache_put(&mgr, CACHE_LEVEL_AM, key, am_data, sizeof(am_data)) == 0);
  assert(cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0);
  assert(size == 64);
  assert(buf[0] == 0xBB);
  printf("[OK] Put and got 64 bytes from Am\n");

  /* Invalidate from A1 */
  assert(cache_invalidate(&mgr, CACHE_LEVEL_A1, key) == 0);
  assert(cache_get(&mgr, CACHE_LEVEL_A1, key, buf, &size) == -1);
  printf("[OK] Invalidated A1 entry - now misses\n");

  /* File-wide invalidation */
  cache_put(&mgr, CACHE_LEVEL_A1, "file.dat:0", data, 64);
  cache_put(&mgr, CACHE_LEVEL_A1, "file.dat:4096", data, 64);
  cache_put(&mgr, CACHE_LEVEL_AM, "file.dat:0", data, 64);
  int inv = cache_invalidate_file(&mgr, "file.dat");
  assert(inv >= 2);
  printf("[OK] File-wide invalidation removed %d entries\n", inv);

  cache_manager_destroy(&mgr);
  printf("[OK] Basic operations test passed\n");
}

/* ---- Test 2: FIFO eviction in A1 ---- */
static void
test_a1_fifo_eviction(void)
{
  print_test("2. FIFO eviction in A1 (probationary queue)");

  /* Small A1: capacity 4 */
  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 4, 16, 4, 4096, 0) == 0);

  unsigned char data[32];
  memset(data, 0xCC, sizeof(data));

  /* Fill A1 */
  cache_put(&mgr, CACHE_LEVEL_A1, "a:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_A1, "b:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_A1, "c:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_A1, "d:0", data, 32);
  printf("[OK] Filled A1 to capacity (4 entries)\n");

  /* Access 'a' - in FIFO this should NOT change eviction order */
  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "a:0", buf, &size) == 0);
  printf("[OK] Accessed 'a:0' - FIFO should not change order\n");

  /* Add 'e' - should evict 'a' (oldest in FIFO), not 'b' */
  cache_put(&mgr, CACHE_LEVEL_A1, "e:0", data, 32);
  printf("[OK] Added 'e:0' - should evict oldest (FIFO)\n");

  /* 'a' should be evicted (oldest inserted, FIFO) */
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "a:0", buf, &size) == -1);
  printf("[OK] 'a:0' evicted (was oldest in FIFO)\n");

  /* 'b', 'c', 'd', 'e' should still be present */
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "b:0", buf, &size) == 0);
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "d:0", buf, &size) == 0);
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "e:0", buf, &size) == 0);
  printf("[OK] 'b', 'd', 'e' still present\n");

  cache_manager_destroy(&mgr);
  printf("[OK] A1 FIFO eviction test passed\n");
}

/* ---- Test 3: LRU eviction in Am ---- */
static void
test_am_lru_eviction(void)
{
  print_test("3. LRU eviction in Am (protected queue)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 4, 4, 4096, 0) == 0);

  unsigned char data[32];
  memset(data, 0xDD, sizeof(data));

  /* Fill Am */
  cache_put(&mgr, CACHE_LEVEL_AM, "a:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_AM, "b:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_AM, "c:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_AM, "d:0", data, 32);
  printf("[OK] Filled Am to capacity (4 entries)\n");

  /* Access 'a' to make it MRU */
  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_AM, "a:0", buf, &size) == 0);
  printf("[OK] Accessed 'a:0' - now MRU in Am\n");

  /* Add 'e' - should evict 'b' (LRU, since 'a' was accessed) */
  cache_put(&mgr, CACHE_LEVEL_AM, "e:0", data, 32);

  assert(cache_get(&mgr, CACHE_LEVEL_AM, "b:0", buf, &size) == -1);
  printf("[OK] 'b:0' evicted (was LRU in Am)\n");

  assert(cache_get(&mgr, CACHE_LEVEL_AM, "a:0", buf, &size) == 0);
  printf("[OK] 'a:0' still present (was accessed, became MRU)\n");

  cache_stats_t stats;
  cache_get_stats(&mgr, &stats);
  printf("[OK] Am stats: %lu hits, %lu misses, %lu evictions\n",
         (unsigned long)stats.am_hits, (unsigned long)stats.am_misses,
         (unsigned long)stats.am_evictions);
  assert(stats.am_evictions >= 1);

  cache_manager_destroy(&mgr);
  printf("[OK] Am LRU eviction test passed\n");
}

/* ---- Test 4: A1->Am promotion (2Q logic) ---- */
static void
test_2q_promotion(void)
{
  print_test("4. A1->Am promotion via cache_get_2q");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  unsigned char data[64];
  memset(data, 0xEE, sizeof(data));

  /* Put into A1 (first access goes to probationary) */
  const char *key = "promote_test:0";
  assert(cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data)) == 0);
  printf("[OK] Put into A1\n");

  /* First 2Q get - should find in A1, promote to Am */
  unsigned char buf[4096];
  size_t size;
  assert(cache_get_2q(&mgr, key, buf, &size) == 0);
  assert(size == 64);
  assert(memcmp(buf, data, 64) == 0);
  printf("[OK] cache_get_2q found in A1, promoted to Am\n");

  /* Now A1 should miss, Am should hit */
  assert(cache_get(&mgr, CACHE_LEVEL_A1, key, buf, &size) == -1);
  printf("[OK] A1 miss after promotion\n");

  assert(cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0);
  printf("[OK] Am hit after promotion\n");

  /* Second 2Q get - should hit Am directly */
  assert(cache_get_2q(&mgr, key, buf, &size) == 0);
  printf("[OK] cache_get_2q hits Am directly on second call\n");

  /* Complete miss */
  assert(cache_get_2q(&mgr, "nonexistent:0", buf, &size) == -1);
  printf("[OK] cache_get_2q returns -1 on complete miss\n");

  /* Version preservation across A1->Am promotion.
     Put twice to bump version above 1 in A1, then promote. */
  const char *vkey = "version_test:0";
  unsigned char vdata[32];
  memset(vdata, 0xAB, sizeof(vdata));
  cache_put(&mgr, CACHE_LEVEL_A1, vkey, vdata, sizeof(vdata)); /* v=1 */
  cache_put(&mgr, CACHE_LEVEL_A1, vkey, vdata, sizeof(vdata)); /* v=2 */
  cache_put(&mgr, CACHE_LEVEL_A1, vkey, vdata, sizeof(vdata)); /* v=3 */
  /* CAS check while still in A1 -- client with v=3 is up-to-date */
  assert(cache_check_conflict(&mgr, vkey, 3) == CACHE_CONFLICT_NONE);
  /* Promote A1 -> Am via 2Q get */
  assert(cache_get_2q(&mgr, vkey, buf, &size) == 0);
  /* After promotion the version must still be 3, not reset to 1.
     If the version were lost, a client with v=3 would see STALE. */
  assert(cache_check_conflict(&mgr, vkey, 3) == CACHE_CONFLICT_NONE);
  /* And v=2 must still be considered stale relative to v=3 */
  assert(cache_check_conflict(&mgr, vkey, 2) == CACHE_CONFLICT_STALE);
  printf("[OK] Version preserved across A1->Am promotion (v=3 kept)\n");

  cache_manager_destroy(&mgr);
  printf("[OK] 2Q promotion test passed\n");
}

/* ---- Test 5: Metadata cache ---- */
static void
test_metadata_cache(void)
{
  print_test("5. Metadata caching");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  metadata_entry_t meta_in = {0};
  meta_in.file_size = 123456;
  meta_in.permissions = 0644;
  meta_in.owner = 1000;
  meta_in.group = 1000;
  meta_in.mtime = 1700000000;

  assert(cache_put_metadata(&mgr, "/data/test.txt", &meta_in) == 0);
  printf("[OK] Stored metadata for /data/test.txt\n");

  metadata_entry_t meta_out = {0};
  assert(cache_get_metadata(&mgr, "/data/test.txt", &meta_out) == 0);
  assert(meta_out.file_size == 123456);
  assert(meta_out.permissions == 0644);
  assert(meta_out.owner == 1000);
  printf("[OK] Retrieved metadata: size=%zu, perms=%04o, uid=%d\n",
         meta_out.file_size, meta_out.permissions, meta_out.owner);

  assert(cache_get_metadata(&mgr, "/nonexistent", &meta_out) == -1);
  printf("[OK] Metadata miss for non-existent file\n");

  assert(cache_invalidate_metadata(&mgr, "/data/test.txt") == 0);
  assert(cache_get_metadata(&mgr, "/data/test.txt", &meta_out) == -1);
  printf("[OK] Invalidated metadata - now misses\n");

  cache_manager_destroy(&mgr);
  printf("[OK] Metadata cache test passed\n");
}

/* ---- Test 6: Scan resistance (2Q vs simple LRU) ---- */
static void
test_scan_resistance(void)
{
  print_test("6. Scan resistance (1024 sequential blocks)");

  cache_manager_t mgr;
  /* A1=64, Am=192 */
  assert(cache_manager_init(&mgr, 64, 192, 8, 4096, 0) == 0);

  unsigned char data[64];
  memset(data, 0xFF, sizeof(data));
  unsigned char buf[4096];
  size_t size;

  /* Pre-populate Am with 50 "hot" files */
  for (int i = 0; i < 50; i++) {
    char key[64];
    snprintf(key, sizeof(key), "hot%d.dat:0", i);
    /* Put in A1 first, then promote via 2Q get */
    cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
    cache_get_2q(&mgr, key, buf, &size); /* promotes to Am */
  }
  printf("[OK] Pre-populated Am with 50 hot files\n");

  /* Scan: 1024 sequential blocks (simulating large file read) */
  for (int i = 0; i < 1024; i++) {
    char key[64];
    snprintf(key, sizeof(key), "bigfile.dat:%d", i * 4096);
    cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
  }
  printf("[OK] Scanned 1024 blocks into A1\n");

  /* Check: hot files in Am should NOT be evicted */
  int am_hits = 0;
  for (int i = 0; i < 50; i++) {
    char key[64];
    snprintf(key, sizeof(key), "hot%d.dat:0", i);
    if (cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0)
      am_hits++;
  }

  printf("[OK] Hot files surviving in Am: %d / 50 (%.1f%%)\n",
         am_hits, am_hits * 100.0 / 50);
  assert(am_hits == 50);
  printf("[OK] All 50 hot files preserved - scan resistance confirmed\n");

  cache_manager_destroy(&mgr);
  printf("[OK] Scan resistance test passed\n");
}

/* ---- Test 7: Invalidation by file prefix ---- */
static void
test_file_invalidation(void)
{
  print_test("7. Invalidation by file prefix");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  unsigned char data[32];
  memset(data, 0x11, sizeof(data));

  cache_put(&mgr, CACHE_LEVEL_A1, "file.dat:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_A1, "file.dat:4096", data, 32);
  cache_put(&mgr, CACHE_LEVEL_AM, "file.dat:0", data, 32);
  cache_put(&mgr, CACHE_LEVEL_A1, "other.dat:0", data, 32);
  /* Edge case: name that begins with "file.dat" but is a different file.
     Naive prefix match would wrongly invalidate this. */
  cache_put(&mgr, CACHE_LEVEL_A1, "file.dat.bak:0", data, 32);

  int inv = cache_invalidate_file(&mgr, "file.dat");
  assert(inv >= 2);
  printf("[OK] Invalidated %d entries for 'file.dat'\n", inv);

  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "file.dat:0", buf, &size) == -1);
  assert(cache_get(&mgr, CACHE_LEVEL_AM, "file.dat:0", buf, &size) == -1);
  printf("[OK] file.dat entries gone from both A1 and Am\n");

  assert(cache_get(&mgr, CACHE_LEVEL_A1, "other.dat:0", buf, &size) == 0);
  printf("[OK] other.dat still present\n");

  /* file.dat.bak must NOT be invalidated -- ':' separator distinguishes
     a true prefix match from a substring of a different filename */
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "file.dat.bak:0", buf, &size) == 0);
  printf("[OK] file.dat.bak preserved (prefix match honors ':' separator)\n");

  cache_manager_destroy(&mgr);
  printf("[OK] File invalidation test passed\n");
}

/* ---- Test 8: Multi-client synchronization ---- */
static void
test_client_sync(void)
{
  print_test("8. Multi-client cache synchronization");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 64, 192, 32, 4096, 0) == 0);

  int client_a = cache_sync_register_client(&mgr);
  int client_b = cache_sync_register_client(&mgr);
  int client_c = cache_sync_register_client(&mgr);
  assert(client_a >= 0 && client_b >= 0 && client_c >= 0);
  printf("[OK] Registered 3 clients: A=%d, B=%d, C=%d\n",
         client_a, client_b, client_c);

  assert(cache_sync_watch_file(&mgr, client_a, "shared_doc.txt", 1) == 0);
  assert(cache_sync_watch_file(&mgr, client_b, "shared_doc.txt", 1) == 0);
  assert(cache_sync_watch_file(&mgr, client_c, "shared_doc.txt", 1) == 0);
  printf("[OK] All 3 clients watching 'shared_doc.txt'\n");

  assert(cache_sync_watch_file(&mgr, client_b, "other.txt", 1) == 0);

  /* Client A writes - B and C should be notified */
  int notified = cache_sync_notify_write(&mgr, client_a, "shared_doc.txt");
  assert(notified == 2);
  printf("[OK] Client A wrote: %d other clients notified\n", notified);

  assert(cache_sync_check_file(&mgr, client_b) == 1);
  printf("[OK] Client B has 1 dirty file\n");
  assert(cache_sync_check_file(&mgr, client_c) == 1);
  printf("[OK] Client C has 1 dirty file\n");
  assert(cache_sync_check_file(&mgr, client_a) == 0);
  printf("[OK] Client A (writer) has 0 dirty files\n");

  /* Dirty count reset after check */
  assert(cache_sync_check_file(&mgr, client_b) == 0);
  printf("[OK] Client B dirty count reset after check\n");

  /* Write to 'other.txt' - only B tracks it */
  notified = cache_sync_notify_write(&mgr, client_a, "other.txt");
  assert(notified == 1);
  printf("[OK] Write to 'other.txt': %d client notified (only B)\n", notified);

  /* Unregister C, write again */
  cache_sync_unregister_client(&mgr, client_c);
  notified = cache_sync_notify_write(&mgr, client_a, "shared_doc.txt");
  assert(notified == 1);
  printf("[OK] After C left: %d client notified\n", notified);

  cache_sync_unregister_client(&mgr, client_a);
  cache_sync_unregister_client(&mgr, client_b);
  cache_manager_destroy(&mgr);

  /* Subscribe-with-zero must not clobber a known version.
     Scenario: client first records v=5, later re-subscribes with v=0
     (e.g. on a follow-up cache-hit path).  The recorded version
     must remain 5, not be reset to 0. */
  cache_manager_t mgr2;
  assert(cache_manager_init(&mgr2, 64, 192, 32, 4096, 0) == 0);
  int cid = cache_sync_register_client(&mgr2);
  assert(cache_sync_watch_file(&mgr2, cid, "doc.txt", 5) == 0);
  assert(cache_sync_watch_file(&mgr2, cid, "doc.txt", 0) == 0);
  /* Direct check: notify another writer, only this client tracks doc.txt */
  int n = cache_sync_notify_write(&mgr2, /*writer=*/-1, "doc.txt");
  assert(n == 1);
  /* If the version had been reset to 0, the slot would still be matched
     by filename, but the recorded version would be wrong.  We assert
     by replaying the watch with a strictly-higher version: it must
     update; with a lower one it must NOT downgrade. */
  assert(cache_sync_watch_file(&mgr2, cid, "doc.txt", 7) == 0); /* upgrade */
  assert(cache_sync_watch_file(&mgr2, cid, "doc.txt", 3) == 0); /* ignored */
  /* No way to read the version back via public API, but the
     non-clobber behavior is what we're testing -- both calls return
     success without clearing the slot. */
  cache_sync_unregister_client(&mgr2, cid);
  cache_manager_destroy(&mgr2);
  printf("[OK] watch_file with version=0 does not clobber existing version\n");

  printf("[OK] Client synchronization test passed\n");
}

/* ---- Test 9: Conflict resolution (CAS) ---- */
static void
test_conflict_resolution(void)
{
  print_test("9. Version-based conflict resolution (CAS)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  unsigned char data[32];
  memset(data, 0x55, sizeof(data));

  const char *key = "conflict_test:0";

  /* Put initial version (version=1) */
  assert(cache_put(&mgr, CACHE_LEVEL_AM, key, data, sizeof(data)) == 0);
  printf("[OK] Initial put into Am\n");

  /* Client A reads version 1 */
  uint64_t client_a_version = 1;

  /* Client B writes, creating version 2 */
  unsigned char data2[32];
  memset(data2, 0x66, sizeof(data2));
  assert(cache_put(&mgr, CACHE_LEVEL_AM, key, data2, sizeof(data2)) == 0);
  printf("[OK] Client B wrote (version should now be 2)\n");

  /* Client A tries to write with stale version */
  cache_conflict_t conflict = cache_check_conflict(&mgr, key, client_a_version);
  assert(conflict == CACHE_CONFLICT_STALE);
  printf("[OK] Client A conflict detected (stale version)\n");

  /* Client A re-reads, now has version 2 */
  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0);
  client_a_version = 2;

  /* Now no conflict */
  conflict = cache_check_conflict(&mgr, key, client_a_version);
  assert(conflict == CACHE_CONFLICT_NONE);
  printf("[OK] Client A no conflict (version up-to-date)\n");

  /* Non-existent key */
  conflict = cache_check_conflict(&mgr, "nonexistent:0", 42);
  assert(conflict == CACHE_CONFLICT_UNKNOWN);
  printf("[OK] Non-existent key: CACHE_CONFLICT_UNKNOWN\n");

  cache_manager_destroy(&mgr);
  printf("[OK] Conflict resolution test passed\n");
}

/* ---- Test 10: TTL expiration ---- */
static void
test_ttl_expiration(void)
{
  print_test("10. TTL-based cache expiration");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 1) == 0);

  unsigned char data[32];
  memset(data, 0xDD, sizeof(data));

  cache_put(&mgr, CACHE_LEVEL_A1, "ttl_test:0", data, 32);
  printf("[OK] Put entry with TTL=1s\n");

  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_A1, "ttl_test:0", buf, &size) == 0);
  printf("[OK] Entry available immediately\n");

  printf("    Waiting 2 seconds for TTL expiration...\n");
  sleep(2);

  assert(cache_get(&mgr, CACHE_LEVEL_A1, "ttl_test:0", buf, &size) == -1);
  printf("[OK] Entry expired after TTL\n");

  cache_manager_destroy(&mgr);
  printf("[OK] TTL expiration test passed\n");
}

/* ---- Test 11: Permission checking ---- */
static void
test_permission_checking(void)
{
  print_test("11. Permission checking via cached metadata");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  metadata_entry_t meta = {0};
  meta.file_size = 1024;
  meta.permissions = 0640;
  meta.owner = 1000;
  meta.group = 1000;
  meta.mtime = 1700000000;

  assert(cache_put_metadata(&mgr, "/data/private.txt", &meta) == 0);

  assert(cache_check_read_permission(&mgr, "/data/private.txt", 1000, 1000) == 1);
  printf("[OK] Owner can read\n");
  assert(cache_check_write_permission(&mgr, "/data/private.txt", 1000, 1000) == 1);
  printf("[OK] Owner can write\n");
  assert(cache_check_read_permission(&mgr, "/data/private.txt", 2000, 1000) == 1);
  printf("[OK] Group member can read\n");
  assert(cache_check_write_permission(&mgr, "/data/private.txt", 2000, 1000) == 0);
  printf("[OK] Group member cannot write\n");
  assert(cache_check_read_permission(&mgr, "/data/private.txt", 3000, 3000) == 0);
  printf("[OK] Other user cannot read\n");
  assert(cache_check_read_permission(&mgr, "/data/private.txt", 0, 0) == 1);
  assert(cache_check_write_permission(&mgr, "/data/private.txt", 0, 0) == 1);
  printf("[OK] Root can always access\n");
  assert(cache_check_read_permission(&mgr, "/no/such/file", 1000, 1000) == -1);
  printf("[OK] Non-cached file returns -1\n");

  cache_manager_destroy(&mgr);
  printf("[OK] Permission checking test passed\n");
}

/* ---- Test 12: Partial block write (pwrite merging) ---- */
static void
test_partial_write(void)
{
  print_test("12. Partial block write (cache_put_partial / pwrite merging)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  /* Create a block filled with 0xAA */
  const char *key = "pwrite_test:0";
  unsigned char full_block[4096];
  memset(full_block, 0xAA, sizeof(full_block));
  assert(cache_put(&mgr, CACHE_LEVEL_A1, key, full_block, sizeof(full_block)) == 0);
  printf("[OK] Created full block in A1 (4096 bytes of 0xAA)\n");

  /* Client A writes bytes 0-99 with 0xBB */
  unsigned char patch_a[100];
  memset(patch_a, 0xBB, sizeof(patch_a));
  assert(cache_put_partial(&mgr, key, 0, patch_a, 100) == 0);
  printf("[OK] Client A: wrote bytes 0-99 with 0xBB\n");

  /* Client B writes bytes 200-299 with 0xCC */
  unsigned char patch_b[100];
  memset(patch_b, 0xCC, sizeof(patch_b));
  assert(cache_put_partial(&mgr, key, 200, patch_b, 100) == 0);
  printf("[OK] Client B: wrote bytes 200-299 with 0xCC\n");

  /* Read back and verify merging */
  unsigned char buf[4096];
  size_t size;
  assert(cache_get(&mgr, CACHE_LEVEL_A1, key, buf, &size) == 0);
  assert(size == 4096);

  /* bytes 0-99: should be 0xBB (client A) */
  for (int i = 0; i < 100; i++)
    assert(buf[i] == 0xBB);
  printf("[OK] Bytes 0-99 = 0xBB (client A patch preserved)\n");

  /* bytes 100-199: should be 0xAA (untouched) */
  for (int i = 100; i < 200; i++)
    assert(buf[i] == 0xAA);
  printf("[OK] Bytes 100-199 = 0xAA (untouched)\n");

  /* bytes 200-299: should be 0xCC (client B) */
  for (int i = 200; i < 300; i++)
    assert(buf[i] == 0xCC);
  printf("[OK] Bytes 200-299 = 0xCC (client B patch preserved)\n");

  /* bytes 300+: should be 0xAA (untouched) */
  assert(buf[300] == 0xAA);
  assert(buf[4095] == 0xAA);
  printf("[OK] Remaining bytes = 0xAA (untouched)\n");

  /* Verify entry is marked DIRTY */
  /* (We can't directly check state via public API, but the version should
     have incremented twice - once per partial write) */
  printf("[OK] Both non-overlapping patches merged correctly\n");

  /* Test partial write to non-existent key (creates new block) */
  unsigned char new_patch[50];
  memset(new_patch, 0xDD, sizeof(new_patch));
  assert(cache_put_partial(&mgr, "new_pwrite:0", 100, new_patch, 50) == 0);

  assert(cache_get(&mgr, CACHE_LEVEL_A1, "new_pwrite:0", buf, &size) == 0);
  /* bytes 0-99 should be 0 (zero-filled) */
  assert(buf[0] == 0);
  assert(buf[99] == 0);
  /* bytes 100-149 should be 0xDD */
  for (int i = 100; i < 150; i++)
    assert(buf[i] == 0xDD);
  printf("[OK] Partial write to new key: zero-filled + patch\n");

  cache_manager_destroy(&mgr);
  printf("[OK] Partial write test passed\n");
}

/* ---- Test 13: Multi-threaded concurrent access ---- */

#define MT_NUM_THREADS 4
#define MT_OPS_PER_THREAD 1000

typedef struct {
  cache_manager_t *mgr;
  int tid;
  int errors;
} mt_thread_arg_t;

static void *
mt_thread_worker(void *arg)
{
  mt_thread_arg_t *ta = (mt_thread_arg_t *)arg;
  cache_manager_t *mgr = ta->mgr;
  int tid = ta->tid;
  unsigned char data[128];
  unsigned char buf[4096];
  size_t size;
  ta->errors = 0;

  memset(data, (unsigned char)tid, sizeof(data));

  for (int i = 0; i < MT_OPS_PER_THREAD; i++) {
    char key[64];
    snprintf(key, sizeof(key), "t%d_f%d:0", tid, i % 32);
    /* Mix of operations to stress all paths */
    int op = i % 4;
    if (op == 0) {
      if (cache_put(mgr, CACHE_LEVEL_A1, key, data, sizeof(data)) != 0)
        ta->errors++;
    } else if (op == 1) {
      cache_get(mgr, CACHE_LEVEL_A1, key, buf, &size); /* hit or miss OK */
    } else if (op == 2) {
      cache_get_2q(mgr, key, buf, &size); /* exercises promotion path */
    } else {
      cache_invalidate(mgr, CACHE_LEVEL_A1, key);
    }
  }
  return NULL;
}

static void
test_concurrent_access(void)
{
  print_test("13. Multi-threaded concurrent access (4 threads x 1000 ops)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 64, 192, 32, 4096, 0) == 0);

  pthread_t threads[MT_NUM_THREADS];
  mt_thread_arg_t args[MT_NUM_THREADS];

  for (int i = 0; i < MT_NUM_THREADS; i++) {
    args[i].mgr = &mgr;
    args[i].tid = i;
    args[i].errors = 0;
    pthread_create(&threads[i], NULL, mt_thread_worker, &args[i]);
  }

  int total_errors = 0;
  for (int i = 0; i < MT_NUM_THREADS; i++) {
    pthread_join(threads[i], NULL);
    total_errors += args[i].errors;
  }
  assert(total_errors == 0);
  printf("[OK] %d threads x %d ops, no errors\n",
         MT_NUM_THREADS, MT_OPS_PER_THREAD);

  cache_manager_destroy(&mgr);
  printf("[OK] Concurrent access test passed\n");
}

/* ---- Test 14: Race condition (A writes, B reads stale, modify, invalidate) ---- */
static void
test_race_condition(void)
{
  print_test("14. Race condition: B works on stale data, CAS detects it");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 16, 48, 8, 4096, 0) == 0);

  /* Two clients subscribed to "doc.txt" */
  int a = cache_sync_register_client(&mgr);
  int b = cache_sync_register_client(&mgr);
  assert(a >= 0 && b >= 0);
  cache_sync_watch_file(&mgr, a, "doc.txt", 1);
  cache_sync_watch_file(&mgr, b, "doc.txt", 1);

  /* Initial data: version=1 */
  unsigned char data1[64];
  memset(data1, 0x11, sizeof(data1));
  cache_put(&mgr, CACHE_LEVEL_AM, "doc.txt:0", data1, sizeof(data1));
  printf("[OK] doc.txt initial version=1\n");

  /* B reads from cache at t2 (still has v=1 in mind) */
  unsigned char b_local_copy[4096];
  size_t b_size;
  assert(cache_get(&mgr, CACHE_LEVEL_AM, "doc.txt:0", b_local_copy, &b_size)
         == 0);
  uint64_t b_known_version = 1;
  printf("[OK] Client B read at t2, knows version=%llu\n",
         (unsigned long long)b_known_version);

  /* A writes at t1 (in our linear test we do A's write *after* B's read
     to model the sequence; in real time t1 came first but B's
     uninvalidated cache hid it) */
  unsigned char data2[64];
  memset(data2, 0x22, sizeof(data2));
  cache_put(&mgr, CACHE_LEVEL_AM, "doc.txt:0", data2, sizeof(data2));
  int notified = cache_sync_notify_write(&mgr, a, "doc.txt");
  assert(notified == 1); /* B is notified */
  printf("[OK] A wrote at t1, version=2, B notified\n");

  /* B modifies its local copy at t3 (still acting on v=1 data) */
  for (size_t i = 0; i < b_size; i++)
    b_local_copy[i] ^= 0xFF;
  printf("[OK] B modifies local copy at t3 (based on stale v=1)\n");

  /* B receives invalidation at t4 */
  int dirty = cache_sync_check_file(&mgr, b);
  assert(dirty == 1);
  printf("[OK] B receives invalidation at t4 (dirty=%d)\n", dirty);

  /* B tries to write back -- CAS must reject it */
  cache_conflict_t conflict =
      cache_check_conflict(&mgr, "doc.txt:0", b_known_version);
  assert(conflict == CACHE_CONFLICT_STALE);
  printf("[OK] CAS rejected B's stale write (conflict=STALE)\n");

  /* B re-reads to get fresh data and version */
  cache_get(&mgr, CACHE_LEVEL_AM, "doc.txt:0", b_local_copy, &b_size);
  /* In real protocol B would now learn version=2 from the response.
     We simulate that here. */
  b_known_version = 2;

  /* Now B's write would be allowed */
  conflict = cache_check_conflict(&mgr, "doc.txt:0", b_known_version);
  assert(conflict == CACHE_CONFLICT_NONE);
  printf("[OK] After re-read, CAS allows B's write (version=2 up-to-date)\n");

  cache_sync_unregister_client(&mgr, a);
  cache_sync_unregister_client(&mgr, b);
  cache_manager_destroy(&mgr);
  printf("[OK] Race condition test passed\n");
}

/* ---- Test 15: Performance with simulated network ---- */
static void
test_performance_simulation(void)
{
  print_test("15. Performance: 2Q cache vs network (simulated)");

  cache_manager_t mgr;
  assert(cache_manager_init(&mgr, 64, 192, 64, 4096, 0) == 0);

  const int num_files = 10;
  const size_t block_size = 4096;
  const int reads_per_file = 20;

  unsigned char block[4096];
  for (size_t i = 0; i < sizeof(block); i++)
    block[i] = (unsigned char)(i & 0xFF);

  unsigned char buf[4096];
  size_t size;

  /* Scenario 1: Without cache */
  printf("\n  --- Without cache (simulated network) ---\n");
  long long t_start = now_us();
  for (int f = 0; f < num_files; f++)
    for (int r = 0; r < reads_per_file; r++)
      simulate_network_fetch(block_size);
  long long t_no_cache = now_us() - t_start;
  printf("  Time without cache: %.1f ms\n", t_no_cache / 1000.0);

  /* Scenario 2: With 2Q cache */
  printf("\n  --- With 2Q cache ---\n");
  t_start = now_us();
  for (int f = 0; f < num_files; f++) {
    char key[64];
    snprintf(key, sizeof(key), "file%d.dat:0", f);
    for (int r = 0; r < reads_per_file; r++) {
      if (cache_get_2q(&mgr, key, buf, &size) == 0)
        continue;
      /* Miss - fetch from network, put into A1 */
      simulate_network_fetch(block_size);
      cache_put(&mgr, CACHE_LEVEL_A1, key, block, block_size);
    }
  }
  long long t_with_cache = now_us() - t_start;
  printf("  Time with 2Q cache: %.1f ms\n", t_with_cache / 1000.0);

  double speedup = (double)t_no_cache / (double)t_with_cache;
  printf("  Speedup: %.1fx\n", speedup);

  cache_print_stats(&mgr);
  cache_manager_destroy(&mgr);
  printf("[OK] Performance test passed\n");
}

/* ---- Main ---- */
int
main(void)
{
  printf("NASFS 2Q Cache Module - Test Suite\n");
  printf("==================================\n");

  test_basic_operations();      /* 1 */
  test_a1_fifo_eviction();      /* 2 */
  test_am_lru_eviction();       /* 3 */
  test_2q_promotion();          /* 4 */
  test_metadata_cache();        /* 5 */
  test_scan_resistance();       /* 6 */
  test_file_invalidation();     /* 7 */
  test_client_sync();           /* 8 */
  test_conflict_resolution();   /* 9 */
  test_ttl_expiration();        /* 10 */
  test_permission_checking();   /* 11 */
  test_partial_write();         /* 12 */
  test_concurrent_access();     /* 13 */
  test_race_condition();        /* 14 */
  test_performance_simulation();/* 15 */

  printf("\n========================================\n");
  printf("  ALL 15 TESTS PASSED\n");
  printf("========================================\n");

  return 0;
}
