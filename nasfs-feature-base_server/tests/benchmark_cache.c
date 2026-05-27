/* tests/benchmark_cache.c -- 2Q Cache performance benchmarks
   Copyright (C) 2025 NASFS Authors

   Measures cache performance under varying parameters:
   1. Cache vs no cache (simulated network, 10 files x 20 reads)
   2. Block size impact (512..16384 bytes)
   3. Scan resistance: 2Q LRU vs simple LRU
   4. Working set size vs cache size
   5. Multi-client synchronization overhead

   Each measurement is repeated 5 times; we report the median and the
   [min, max] interval as a basic confidence-interval proxy.

   Compile:
     gcc -std=c11 -Wall -Wextra -pedantic \
       -I ../server/include \
       benchmark_cache.c ../server/src/storage/cache.c \
       ../server/src/logging/log.c \
       -o benchmark_cache

   Run:
     ./benchmark_cache                    */

#define _POSIX_C_SOURCE 200809L
#define _BSD_SOURCE
#define _DEFAULT_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>

#include "storage/cache.h"

/* ---- Timing helper ---- */
static long long
now_us(void)
{
  struct timeval tv;
  gettimeofday(&tv, NULL);
  return (long long)tv.tv_sec * 1000000LL + tv.tv_usec;
}

/* ---- Repetition count for each measurement ---- */
#define NRUNS 5

/* ---- Sort-and-pick-median helper (5 samples) ---- */
static double
median_of_5(double a[5])
{
  /* simple insertion sort */
  for (int i = 1; i < 5; i++) {
    double key = a[i];
    int j = i - 1;
    while (j >= 0 && a[j] > key) {
      a[j + 1] = a[j];
      j--;
    }
    a[j + 1] = key;
  }
  return a[2];
}

static double
min_of_5(const double a[5])
{
  double m = a[0];
  for (int i = 1; i < 5; i++)
    if (a[i] < m)
      m = a[i];
  return m;
}

static double
max_of_5(const double a[5])
{
  double m = a[0];
  for (int i = 1; i < 5; i++)
    if (a[i] > m)
      m = a[i];
  return m;
}

/* ---- Simulated network parameters ---- */
#define SIM_LATENCY_US 5000 /* 5 ms round-trip */
#define SIM_BANDWIDTH  100  /* 100 bytes/us = 100 MB/s */

static void
sim_network(size_t sz)
{
  usleep(SIM_LATENCY_US + (int)(sz / SIM_BANDWIDTH));
}

/* ---- Benchmark 1: Cache vs no cache ---- */
static void
bench_cache_vs_nocache(void)
{
  printf("\n=== Benchmark 1: Cache vs no cache (simulated network) ===\n");
  printf("  (10 files, 20 reads each, block=4096, RTT=5ms, BW=100MB/s, n=%d)\n\n",
         NRUNS);

  const int num_files = 10;
  const int reads_per = 20;
  const size_t bsz = 4096;
  unsigned char block[4096], buf[4096];
  size_t size;

  for (size_t i = 0; i < sizeof(block); i++)
    block[i] = (unsigned char)(i & 0xFF);

  double nocache_ms[NRUNS];
  double cached_ms[NRUNS];
  double speedup[NRUNS];
  double am_rates[NRUNS];

  for (int r = 0; r < NRUNS; r++) {
    /* Without cache */
    long long t0 = now_us();
    for (int f = 0; f < num_files; f++)
      for (int rr = 0; rr < reads_per; rr++)
        sim_network(bsz);
    long long t_nocache = now_us() - t0;

    /* With 2Q cache (A1=64, Am=192) */
    cache_manager_t mgr;
    cache_manager_init(&mgr, 64, 192, 64, bsz, 0);

    long long t1 = now_us();
    for (int f = 0; f < num_files; f++) {
      char key[64];
      snprintf(key, sizeof(key), "file%d.dat:0", f);
      for (int rr = 0; rr < reads_per; rr++) {
        if (cache_get_2q(&mgr, key, buf, &size) == 0)
          continue;
        sim_network(bsz);
        cache_put(&mgr, CACHE_LEVEL_A1, key, block, bsz);
      }
    }
    long long t_cached = now_us() - t1;

    cache_stats_t st;
    cache_get_stats(&mgr, &st);
    uint64_t total_am = st.am_hits + st.am_misses;
    double am_rate = total_am > 0 ? (double)st.am_hits / total_am * 100.0 : 0.0;

    nocache_ms[r] = t_nocache / 1000.0;
    cached_ms[r] = t_cached / 1000.0;
    speedup[r] = (double)t_nocache / (double)t_cached;
    am_rates[r] = am_rate;

    cache_manager_destroy(&mgr);
  }

  double nc_min = min_of_5(nocache_ms), nc_max = max_of_5(nocache_ms);
  double c_min = min_of_5(cached_ms),  c_max = max_of_5(cached_ms);
  double sp_min = min_of_5(speedup),   sp_max = max_of_5(speedup);
  double am_min = min_of_5(am_rates),  am_max = max_of_5(am_rates);

  double nc_med = median_of_5(nocache_ms);
  double c_med  = median_of_5(cached_ms);
  double sp_med = median_of_5(speedup);
  double am_med = median_of_5(am_rates);

  printf("  Without cache: median %.1f ms (min %.1f, max %.1f, n=%d)\n",
         nc_med, nc_min, nc_max, NRUNS);
  printf("  With 2Q cache: median %.1f ms (min %.1f, max %.1f, n=%d)\n",
         c_med, c_min, c_max, NRUNS);
  printf("  Speedup:       median %.1fx (min %.1fx, max %.1fx, n=%d)\n",
         sp_med, sp_min, sp_max, NRUNS);
  printf("  Am hit rate:   median %.1f%% (min %.1f%%, max %.1f%%, n=%d)\n",
         am_med, am_min, am_max, NRUNS);
}

/* ---- Benchmark 2: Block size impact ---- */
static void
bench_block_size(void)
{
  printf("\n=== Benchmark 2: Block size impact on throughput ===\n");
  printf("  (A1=64, Am=192, 1000 operations, n=%d per row)\n", NRUNS);
  printf("  Cells are: median [min..max] ops/s\n\n");
  printf("  %-12s  %-28s  %-28s  %-12s\n",
         "Block Size", "Put (ops/s)", "Get (ops/s)", "Memory (KB)");
  printf("  %-12s  %-28s  %-28s  %-12s\n",
         "----------", "-----------", "-----------", "-----------");

  size_t block_sizes[] = {512, 1024, 2048, 4096, 8192, 16384};
  int nbs = (int)(sizeof(block_sizes) / sizeof(block_sizes[0]));
  const int ops = 1000;

  for (int bi = 0; bi < nbs; bi++) {
    size_t bsz = block_sizes[bi];

    double put_ops_arr[NRUNS];
    double get_ops_arr[NRUNS];

    for (int r = 0; r < NRUNS; r++) {
      cache_manager_t mgr;
      cache_manager_init(&mgr, 64, 192, 64, bsz, 0);

      unsigned char *data = malloc(bsz);
      unsigned char *buf = malloc(bsz);
      memset(data, 0xAA, bsz);
      size_t size;

      /* Benchmark put (into A1) */
      long long t_start = now_us();
      for (int i = 0; i < ops; i++) {
        char key[64];
        snprintf(key, sizeof(key), "bench:%d", i % 256);
        cache_put(&mgr, CACHE_LEVEL_A1, key, data, bsz);
      }
      long long t_put = now_us() - t_start;

      /* Benchmark get (from A1) */
      t_start = now_us();
      for (int i = 0; i < ops; i++) {
        char key[64];
        snprintf(key, sizeof(key), "bench:%d", i % 256);
        cache_get(&mgr, CACHE_LEVEL_A1, key, buf, &size);
      }
      long long t_get = now_us() - t_start;

      put_ops_arr[r] = (double)ops / (t_put / 1000000.0);
      get_ops_arr[r] = (double)ops / (t_get / 1000000.0);

      free(data);
      free(buf);
      cache_manager_destroy(&mgr);
    }

    double put_min = min_of_5(put_ops_arr), put_max = max_of_5(put_ops_arr);
    double get_min = min_of_5(get_ops_arr), get_max = max_of_5(get_ops_arr);
    double put_med = median_of_5(put_ops_arr);
    double get_med = median_of_5(get_ops_arr);

    size_t mem_kb = (256 * bsz) / 1024;

    char bs_str[16];
    char put_cell[64], get_cell[64];
    snprintf(bs_str, sizeof(bs_str), "%zu B", bsz);
    snprintf(put_cell, sizeof(put_cell), "%.0f [%.0f..%.0f]",
             put_med, put_min, put_max);
    snprintf(get_cell, sizeof(get_cell), "%.0f [%.0f..%.0f]",
             get_med, get_min, get_max);
    printf("  %-12s  %-28s  %-28s  %zu\n",
           bs_str, put_cell, get_cell, mem_kb);
  }
}

/* ---- Benchmark 3: Scan resistance (2Q vs simple LRU) ---- */
static void
bench_scan_resistance(void)
{
  printf("\n=== Benchmark 3: Scan resistance (2Q LRU vs simple LRU) ===\n");
  printf("  (50 hot files + 500-block scan, cache=256, n=%d per row)\n", NRUNS);
  printf("  Cells are: median [min..max]\n\n");
  printf("  %-14s  %-24s  %-24s  %-16s\n",
         "Algorithm", "Hot hit rate (%)", "Overall rate (%)", "Hot evictions");
  printf("  %-14s  %-24s  %-24s  %-16s\n",
         "---------", "----------------", "----------------", "-------------");

  const int hot_files = 50;
  const int scan_blocks = 500;
  unsigned char data[64], buf[4096];
  size_t size;
  memset(data, 0xFF, sizeof(data));

  /* ---- Simple LRU (single queue, capacity=256) ---- */
  {
    double hot_rate_arr[NRUNS];
    double overall_arr[NRUNS];
    double hot_evicted_arr[NRUNS];

    for (int r = 0; r < NRUNS; r++) {
      cache_manager_t mgr;
      /* Use Am only (Am=256), A1=0 effectively simulates simple LRU */
      cache_manager_init(&mgr, 256, 256, 8, 4096, 0);

      /* Populate with hot files (directly into Am for simple LRU sim) */
      for (int i = 0; i < hot_files; i++) {
        char key[64];
        snprintf(key, sizeof(key), "hot%d.dat:0", i);
        cache_put(&mgr, CACHE_LEVEL_AM, key, data, sizeof(data));
      }

      /* Scan: 500 blocks go into Am (simple LRU = everything in one queue) */
      for (int i = 0; i < scan_blocks; i++) {
        char key[64];
        snprintf(key, sizeof(key), "scan.dat:%d", i * 4096);
        cache_put(&mgr, CACHE_LEVEL_AM, key, data, sizeof(data));
      }

      /* Check hot file survival */
      int hot_hits = 0;
      for (int i = 0; i < hot_files; i++) {
        char key[64];
        snprintf(key, sizeof(key), "hot%d.dat:0", i);
        if (cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0)
          hot_hits++;
      }

      int hot_evicted = hot_files - hot_hits;
      double hot_rate = (double)hot_hits / hot_files * 100.0;

      cache_stats_t st;
      cache_get_stats(&mgr, &st);
      uint64_t total = st.am_hits + st.am_misses;
      double overall = total > 0 ? (double)st.am_hits / total * 100.0 : 0.0;

      hot_rate_arr[r] = hot_rate;
      overall_arr[r] = overall;
      hot_evicted_arr[r] = (double)hot_evicted;

      cache_manager_destroy(&mgr);
    }

    double hr_med = median_of_5(hot_rate_arr);
    double hr_min = min_of_5(hot_rate_arr), hr_max = max_of_5(hot_rate_arr);
    double ov_med = median_of_5(overall_arr);
    double ov_min = min_of_5(overall_arr), ov_max = max_of_5(overall_arr);
    double he_med = median_of_5(hot_evicted_arr);
    double he_min = min_of_5(hot_evicted_arr), he_max = max_of_5(hot_evicted_arr);

    char c1[64], c2[64], c3[64];
    snprintf(c1, sizeof(c1), "%.1f [%.1f..%.1f]", hr_med, hr_min, hr_max);
    snprintf(c2, sizeof(c2), "%.1f [%.1f..%.1f]", ov_med, ov_min, ov_max);
    snprintf(c3, sizeof(c3), "%.0f [%.0f..%.0f]", he_med, he_min, he_max);
    printf("  %-14s  %-24s  %-24s  %-16s\n", "Simple LRU", c1, c2, c3);
  }

  /* ---- 2Q LRU (A1=64 FIFO + Am=192 LRU) ---- */
  {
    double hot_rate_arr[NRUNS];
    double overall_arr[NRUNS];
    double hot_evicted_arr[NRUNS];

    for (int r = 0; r < NRUNS; r++) {
      cache_manager_t mgr;
      cache_manager_init(&mgr, 64, 192, 8, 4096, 0);

      /* Populate Am with hot files (put A1 then promote) */
      for (int i = 0; i < hot_files; i++) {
        char key[64];
        snprintf(key, sizeof(key), "hot%d.dat:0", i);
        cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
        cache_get_2q(&mgr, key, buf, &size); /* promotes to Am */
      }

      /* Scan: 500 blocks go into A1 only */
      for (int i = 0; i < scan_blocks; i++) {
        char key[64];
        snprintf(key, sizeof(key), "scan.dat:%d", i * 4096);
        cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
      }

      /* Check hot file survival in Am */
      int hot_hits = 0;
      for (int i = 0; i < hot_files; i++) {
        char key[64];
        snprintf(key, sizeof(key), "hot%d.dat:0", i);
        if (cache_get(&mgr, CACHE_LEVEL_AM, key, buf, &size) == 0)
          hot_hits++;
      }

      int hot_evicted = hot_files - hot_hits;
      double hot_rate = (double)hot_hits / hot_files * 100.0;

      cache_stats_t st;
      cache_get_stats(&mgr, &st);
      uint64_t total_am = st.am_hits + st.am_misses;
      double overall = total_am > 0 ? (double)st.am_hits / total_am * 100.0 : 0.0;

      hot_rate_arr[r] = hot_rate;
      overall_arr[r] = overall;
      hot_evicted_arr[r] = (double)hot_evicted;

      cache_manager_destroy(&mgr);
    }

    double hr_med = median_of_5(hot_rate_arr);
    double hr_min = min_of_5(hot_rate_arr), hr_max = max_of_5(hot_rate_arr);
    double ov_med = median_of_5(overall_arr);
    double ov_min = min_of_5(overall_arr), ov_max = max_of_5(overall_arr);
    double he_med = median_of_5(hot_evicted_arr);
    double he_min = min_of_5(hot_evicted_arr), he_max = max_of_5(hot_evicted_arr);

    char c1[64], c2[64], c3[64];
    snprintf(c1, sizeof(c1), "%.1f [%.1f..%.1f]", hr_med, hr_min, hr_max);
    snprintf(c2, sizeof(c2), "%.1f [%.1f..%.1f]", ov_med, ov_min, ov_max);
    snprintf(c3, sizeof(c3), "%.0f [%.0f..%.0f]", he_med, he_min, he_max);
    printf("  %-14s  %-24s  %-24s  %-16s\n", "2Q LRU", c1, c2, c3);
  }
}

/* ---- Benchmark 4: Working set size vs cache size ---- */
static void
bench_working_set(void)
{
  printf("\n=== Benchmark 4: Working set size vs cache size ===\n");
  printf("  (A1=64, Am=192, 2000 operations, n=%d per row)\n", NRUNS);
  printf("  Cells are: median [min..max]\n\n");
  printf("  %-14s  %-22s  %-22s  %-22s\n",
         "Working Set", "Hit Rate (%)", "Evictions", "Time (ms)");
  printf("  %-14s  %-22s  %-22s  %-22s\n",
         "-----------", "------------", "---------", "---------");

  const int total_ops = 2000;
  int working_sets[] = {16, 32, 64, 128, 256};
  int nws = (int)(sizeof(working_sets) / sizeof(working_sets[0]));

  unsigned char data[256], buf[4096];
  memset(data, 0xBB, sizeof(data));
  size_t size;

  for (int wi = 0; wi < nws; wi++) {
    int ws = working_sets[wi];

    double rate_arr[NRUNS];
    double ev_arr[NRUNS];
    double time_arr[NRUNS];

    for (int r = 0; r < NRUNS; r++) {
      cache_manager_t mgr;
      cache_manager_init(&mgr, 64, 192, 32, 4096, 0);

      long long t_start = now_us();
      for (int i = 0; i < total_ops; i++) {
        char key[64];
        snprintf(key, sizeof(key), "ws%d.dat:0", i % ws);

        if (cache_get_2q(&mgr, key, buf, &size) != 0) {
          /* Miss - put into A1 */
          cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
        }
      }
      long long t_elapsed = now_us() - t_start;

      cache_stats_t st;
      cache_get_stats(&mgr, &st);
      uint64_t a1_total = st.a1_hits + st.a1_misses;
      uint64_t am_total = st.am_hits + st.am_misses;
      uint64_t all_hits = st.a1_hits + st.am_hits;
      uint64_t all_total = a1_total + am_total;
      double rate = all_total > 0 ? (double)all_hits / all_total * 100.0 : 0.0;
      uint64_t evictions = st.a1_evictions + st.am_evictions;

      rate_arr[r] = rate;
      ev_arr[r] = (double)evictions;
      time_arr[r] = t_elapsed / 1000.0;

      cache_manager_destroy(&mgr);
    }

    double rate_med = median_of_5(rate_arr);
    double rate_min = min_of_5(rate_arr), rate_max = max_of_5(rate_arr);
    double ev_med = median_of_5(ev_arr);
    double ev_min = min_of_5(ev_arr), ev_max = max_of_5(ev_arr);
    double t_med = median_of_5(time_arr);
    double t_min = min_of_5(time_arr), t_max = max_of_5(time_arr);

    char ws_str[32], rate_cell[64], ev_cell[64], time_cell[64];
    snprintf(ws_str, sizeof(ws_str), "%d files", ws);
    snprintf(rate_cell, sizeof(rate_cell), "%.1f [%.1f..%.1f]",
             rate_med, rate_min, rate_max);
    snprintf(ev_cell, sizeof(ev_cell), "%.0f [%.0f..%.0f]",
             ev_med, ev_min, ev_max);
    snprintf(time_cell, sizeof(time_cell), "%.1f [%.1f..%.1f]",
             t_med, t_min, t_max);
    printf("  %-14s  %-22s  %-22s  %-22s\n",
           ws_str, rate_cell, ev_cell, time_cell);
  }
}

/* ---- Benchmark 5: Multi-client synchronization overhead ---- */
static void
bench_sync_overhead(void)
{
  printf("\n=== Benchmark 5: Multi-client sync overhead ===\n");
  printf("  (Each client watches 10 of 100 files, 100 writes, n=%d per row)\n",
         NRUNS);
  printf("  Cells are: median [min..max]\n\n");
  printf("  %-8s  %-22s  %-22s  %-22s\n",
         "Clients", "No sync (ms)", "With sync (ms)", "Notif/write (avg)");
  printf("  %-8s  %-22s  %-22s  %-22s\n",
         "-------", "------------", "--------------", "-----------------");

  int client_counts[] = {2, 4, 8, 16, 32, 64};
  int ncc = (int)(sizeof(client_counts) / sizeof(client_counts[0]));
  const int writes = 100;
  const int files_per_client = 10;
  const int total_files = 100;
  unsigned char data[256];
  memset(data, 0xCC, sizeof(data));

  for (int ci = 0; ci < ncc; ci++) {
    int nc = client_counts[ci];

    double nosync_arr[NRUNS];
    double sync_arr[NRUNS];
    double notif_arr[NRUNS];

    for (int r = 0; r < NRUNS; r++) {
      cache_manager_t mgr;
      cache_manager_init(&mgr, 256, 768, 64, 4096, 0);

      /* Baseline: writes without sync */
      long long t_start = now_us();
      for (int w = 0; w < writes; w++) {
        char key[64];
        snprintf(key, sizeof(key), "syncfile%d:0", w % total_files);
        cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
      }
      long long t_nosync = now_us() - t_start;

      /* With sync */
      cache_manager_destroy(&mgr);
      cache_manager_init(&mgr, 256, 768, 64, 4096, 0);

      int ids[64];
      for (int i = 0; i < nc && i < 64; i++) {
        ids[i] = cache_sync_register_client(&mgr);
        /* Each client watches 10 files out of 100 */
        for (int j = 0; j < files_per_client; j++) {
          char fname[64];
          snprintf(fname, sizeof(fname), "syncfile%d",
                   (i * files_per_client + j) % total_files);
          cache_sync_watch_file(&mgr, ids[i], fname, 1);
        }
      }

      int total_notified = 0;
      t_start = now_us();
      for (int w = 0; w < writes; w++) {
        char key[64], fname[64];
        snprintf(key, sizeof(key), "syncfile%d:0", w % total_files);
        snprintf(fname, sizeof(fname), "syncfile%d", w % total_files);
        cache_put(&mgr, CACHE_LEVEL_A1, key, data, sizeof(data));
        total_notified += cache_sync_notify_write(&mgr, ids[0], fname);
      }
      long long t_sync = now_us() - t_start;

      double avg_notif = (double)total_notified / writes;

      for (int i = 0; i < nc && i < 64; i++)
        cache_sync_unregister_client(&mgr, ids[i]);

      nosync_arr[r] = t_nosync / 1000.0;
      sync_arr[r] = t_sync / 1000.0;
      notif_arr[r] = avg_notif;

      cache_manager_destroy(&mgr);
    }

    double ns_med = median_of_5(nosync_arr);
    double ns_min = min_of_5(nosync_arr), ns_max = max_of_5(nosync_arr);
    double s_med = median_of_5(sync_arr);
    double s_min = min_of_5(sync_arr), s_max = max_of_5(sync_arr);
    double n_med = median_of_5(notif_arr);
    double n_min = min_of_5(notif_arr), n_max = max_of_5(notif_arr);

    char nc_str[16], c1[64], c2[64], c3[64];
    snprintf(nc_str, sizeof(nc_str), "%d", nc);
    snprintf(c1, sizeof(c1), "%.1f [%.1f..%.1f]", ns_med, ns_min, ns_max);
    snprintf(c2, sizeof(c2), "%.1f [%.1f..%.1f]", s_med, s_min, s_max);
    snprintf(c3, sizeof(c3), "%.1f [%.1f..%.1f]", n_med, n_min, n_max);
    printf("  %-8s  %-22s  %-22s  %-22s\n", nc_str, c1, c2, c3);
  }
}

/* ---- Main ---- */
int
main(void)
{
  printf("=============================================\n");
  printf("  NASFS 2Q Cache - Performance Benchmarks\n");
  printf("  (each measurement repeated n=%d times;\n", NRUNS);
  printf("   reported as median [min..max])\n");
  printf("=============================================\n");

  bench_cache_vs_nocache();
  bench_block_size();
  bench_scan_resistance();
  bench_working_set();
  bench_sync_overhead();

  printf("\n=============================================\n");
  printf("  All benchmarks completed\n");
  printf("=============================================\n");

  return 0;
}
