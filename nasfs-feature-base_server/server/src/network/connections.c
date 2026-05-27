/* server/src/network/connections.c -- Client connection handling
   Copyright (C) 2025 Nikita Morozov (@NikitosKey)

   This file is part of NASFS server.
   Handles client socket connections and implements the echo protocol.  */

/* Ensure POSIX extensions are available before any includes.  */
#if !defined(_POSIX_C_SOURCE) || _POSIX_C_SOURCE < 200809L
#undef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/syslimits.h>
#elif defined(__linux__)
#include <linux/limits.h>
#else
// Fallback for unsupported platforms
#define PATH_MAX 4096
#endif

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include "config/config.h"
#include "logging/log.h"
#include "network/connections.h"
#include "storage/cache.h"
#include "utils/signal_handler.h"

/* Global cache manager defined in main.c.  */
extern cache_manager_t g_cache_manager;

/* Maximum amount of data to send in one chunk.  */
#define MAX_SEND_CHUNK 1048576 /* 1MB */

/* USER COMMANDS MACROS.  */
#define GET_COMMAND "GET"
#define PUT_COMMAND "PUT"
#define BUFFER_SIZE 4096 /* Increased buffer size for better performance */

/* Handle a client connection in a separate thread.
   Accepts a client socket descriptor via CLIENT_SOCKET_PTR (which is freed),
   sends a greeting message, then processes commands until the client
   disconnects or a timeout/error occurs.

   This function runs in its own thread for each client connection.
   The thread is set to detach mode before termination.  */
void *handle_client(void *client_ctx_ptr) {
  client_context_t *ctx = (client_context_t *)client_ctx_ptr;
  int client_sock = ctx->client_socket;
  server_config_t *config = ctx->config;
  free(client_ctx_ptr);

  char buffer[BUFFER_SIZE];
  ssize_t bytes_received;

  /* Register this client for cache synchronization */
  int cache_client_id = -1;
  if (g_cache_manager.enabled)
    cache_client_id = cache_sync_register_client(&g_cache_manager);

  /* Send greeting message to client */
  const char *greeting = "Welcome to NASFS server!\n";
  send(client_sock, greeting, strlen(greeting), 0);

  while (server_running) {
    bytes_received = recv(client_sock, buffer, sizeof(buffer) - 1, 0);

    if (bytes_received < 0) {
      if (errno == EWOULDBLOCK || errno == EAGAIN) {
        log_all(LOG_WARNING, "Client timeout reached");
        break;
      }
      log_all(LOG_ERROR, "Receive error: %s", strerror(errno));
      break;
    }

    if (bytes_received == 0) {
      log_all(LOG_INFO, "Client disconnected");
      break;
    }

    buffer[bytes_received] = '\0';
    log_all(LOG_DEBUG, "Received from client: '%s'", buffer);

    /* Debug: Print each byte received to identify invisible characters */
    log_all(LOG_DEBUG, "Received bytes in hex:");
    for (int i = 0; i < bytes_received; i++) {
      log_all(LOG_DEBUG, "[%d]: %02X (%c)", i, buffer[i],
              isprint(buffer[i]) ? buffer[i] : '.');
    }

    /* Trim any leading whitespace manually */
    int start_idx = 0;
    while (start_idx < bytes_received &&
           (buffer[start_idx] == ' ' || buffer[start_idx] == '\t' ||
            buffer[start_idx] == '\r' || buffer[start_idx] == '\n')) {
      start_idx++;
    }

    char *command = strtok(buffer + start_idx, " \t\n\r");
    if (command) {
      log_all(LOG_DEBUG, "Parsed command: '%s'", command);

      if (strcmp(command, "GET") == 0) {
        char *filepath = strtok(NULL, " \t\n\r");
        log_all(LOG_DEBUG, "%s", filepath);
        if (filepath) {
          log_all(LOG_INFO, "Client requested file: %s", filepath);

          /* Build full path using config->storage_dir */
          char full_path[PATH_MAX];
          if (config->storage_dir) {
            snprintf(full_path, sizeof(full_path), "%s/%s", config->storage_dir,
                     filepath);
            log_all(LOG_DEBUG, "Full path: %s", full_path);
          } else {
            strncpy(full_path, filepath, sizeof(full_path) - 1);
            full_path[sizeof(full_path) - 1] = '\0';
            log_all(LOG_WARNING, "FileDir not set, using relative path: %s",
                    full_path);
          }

          /* Check read permission via cached metadata */
          if (g_cache_manager.enabled) {
            int perm = cache_check_read_permission(&g_cache_manager, filepath,
                                                    getuid(), getgid());
            if (perm == 0) {
              log_all(LOG_WARNING, "Read permission denied for: %s", filepath);
              const char *err = "ERROR: Permission denied\n";
              send(client_sock, err, strlen(err), 0);
              continue;
            }
            /* perm == -1 means metadata not cached — proceed with fs check */
          }

          /* Check for pending cache invalidations from other clients */
          if (g_cache_manager.enabled && cache_client_id >= 0) {
            int dirty = cache_sync_check_file(&g_cache_manager,
                                               cache_client_id);
            if (dirty > 0)
              log_all(LOG_INFO, "Client %d: %d files invalidated by others",
                      cache_client_id, dirty);
          }

          /* Try to serve file from cache (2Q: Am protected, A1 probationary).
             Files are stored block by block under keys "filepath:offset".
             We iterate offsets 0, B, 2B, ... until the first miss; if the
             very first block (offset 0) misses, fall back to disk. */
          int served_from_cache = 0;
          if (g_cache_manager.enabled) {
            size_t block_sz =
                g_cache_manager.levels[CACHE_LEVEL_AM]->block_size;
            unsigned char *cache_buf = malloc(block_sz);
            size_t cached_size = 0;
            char cache_key[PATH_MAX + 32];

            /* Probe first block at offset 0 */
            snprintf(cache_key, sizeof(cache_key), "%s:0", filepath);
            if (cache_buf &&
                cache_get_2q(&g_cache_manager, cache_key,
                             cache_buf, &cached_size) == 0) {
              /* First block found -- serve all available blocks */
              const char *response_ok = "OK\n";
              send(client_sock, response_ok, strlen(response_ok), 0);
              send(client_sock, cache_buf, cached_size, 0);

              size_t total_sent = cached_size;
              size_t off = block_sz;

              while (cache_buf) {
                snprintf(cache_key, sizeof(cache_key), "%s:%zu",
                         filepath, off);
                if (cache_get_2q(&g_cache_manager, cache_key,
                                 cache_buf, &cached_size) != 0)
                  break; /* missing block -- end of cached portion */
                send(client_sock, cache_buf, cached_size, 0);
                total_sent += cached_size;
                off += block_sz;
              }

              log_all(LOG_INFO,
                      "Cache HIT for: %s (%zu bytes from %zu blocks)",
                      filepath, total_sent, off / block_sz);
              shutdown(client_sock, SHUT_WR);

              /* Track this file for sync notifications.
                 Pass version=0 to mean "subscribe without changing
                 the recorded version" (see cache_sync_watch_file). */
              if (cache_client_id >= 0) {
                cache_sync_watch_file(&g_cache_manager, cache_client_id,
                                      filepath, 0);
              }
              served_from_cache = 1;
            }
            free(cache_buf);
          }

          if (!served_from_cache) {
          FILE *file = fopen(full_path, "rb");

          if (file) {
            log_all(LOG_INFO, "Sending file: %s (from %s)", filepath,
                    config->storage_dir ? config->storage_dir
                                        : "current directory");

            /* Get file size for logging */
            struct stat file_stat;
            fstat(fileno(file), &file_stat);
            size_t file_size = file_stat.st_size;
            log_all(LOG_INFO, "Cache MISS, reading from disk: %s (%zu bytes)",
                    full_path, file_size);

            /* Cache metadata */
            if (g_cache_manager.enabled) {
              metadata_entry_t meta = {0};
              meta.file_size = file_size;
              meta.permissions = file_stat.st_mode;
              meta.owner = file_stat.st_uid;
              meta.group = file_stat.st_gid;
              meta.mtime = file_stat.st_mtime;
              cache_put_metadata(&g_cache_manager, filepath, &meta);
            }

            /* Send OK response */
            const char *response_ok = "OK\n";
            send(client_sock, response_ok, strlen(response_ok), 0);

            /* Send file in chunks and cache each block */
            char file_buffer[BUFFER_SIZE];
            size_t bytes_read;
            size_t total_sent = 0;
            size_t last_progress = 0;
            size_t block_offset = 0;

            while ((bytes_read =
                        fread(file_buffer, 1, sizeof(file_buffer), file)) > 0) {
              ssize_t bytes_sent =
                  send(client_sock, file_buffer, bytes_read, 0);
              if (bytes_sent < 0) {
                log_all(LOG_ERROR, "Failed to send data: %s", strerror(errno));
                break;
              }
              total_sent += bytes_sent;

              /* Cache this block into A1 (probationary); 2Q promotes to Am
                 on re-access */
              if (g_cache_manager.enabled) {
                char cache_key[PATH_MAX + 32];
                snprintf(cache_key, sizeof(cache_key), "%s:%zu", filepath,
                         block_offset);
                cache_put(&g_cache_manager, CACHE_LEVEL_A1, cache_key,
                          (unsigned char *)file_buffer, bytes_read);

                /* Track file for sync if first block */
                if (block_offset == 0 && cache_client_id >= 0) {
                  cache_sync_watch_file(&g_cache_manager, cache_client_id,
                                        filepath, 0);
                }
              }
              block_offset += bytes_read;

              /* Log progress for large files */
              if (file_size > 1048576 &&
                  (total_sent - last_progress) > 1048576) {
                log_all(LOG_DEBUG, "Sent %zu of %zu bytes (%.1f%%)", total_sent,
                        file_size, (double)total_sent / file_size * 100);
                last_progress = total_sent;
              }
            }

            /* Make sure all data is sent before closing */
            fsync(fileno(file));
            fclose(file);

            /* Signal end of transfer with a properly closed connection */
            shutdown(client_sock, SHUT_WR);
            log_all(LOG_INFO, "Finished sending file: %s (%zu of %zu bytes)",
                    full_path, total_sent, file_size);
          } else {
            log_all(LOG_ERROR, "Failed to open file: %s (full path: %s)",
                    filepath, full_path);
            const char *response_error = "ERROR: Failed to open file\n";
            send(client_sock, response_error, strlen(response_error), 0);
          }
          } /* end if (!served_from_cache) */
        } else {
          log_all(LOG_WARNING, "GET command received without filepath");
          const char *response_error = "ERROR: No filepath provided\n";
          send(client_sock, response_error, strlen(response_error), 0);
        }
      } else if (strcmp(command, "PUT") == 0 ||
                 strncmp(command, "PUT", 3) == 0) {
        /* Format: PUT filename filesize */
        /* Handle case where the PUT command might have extra characters */
        if (strcmp(command, "PUT") != 0) {
          log_all(LOG_WARNING,
                  "Detected malformed PUT command, trying to correct");
        }

        /* Protocol:  PUT <filename> <size> [<client_version>]
           The optional client_version is the version that the client
           last read; the server will reject the write if its current
           version is newer (CAS).  If omitted (or 0), the server
           skips the version check -- this preserves backward
           compatibility with clients that do not yet send versions. */
        char *filepath = strtok(NULL, " \t\n\r");
        char *filesizeStr = strtok(NULL, " \t\n\r");
        char *versionStr = strtok(NULL, " \t\n\r");

        if (filepath && filesizeStr) {
          long filesize = atol(filesizeStr);
          uint64_t client_version =
              versionStr ? (uint64_t)strtoull(versionStr, NULL, 10) : 0;
          log_all(LOG_INFO,
                  "Client wants to upload file: %s (%ld bytes, client_v=%llu)",
                  filepath, filesize,
                  (unsigned long long)client_version);

          /* full_path is filled below; declared here so the conflict
             path can override it via goto put_open_file. */
          char full_path[PATH_MAX];
          full_path[0] = '\0';

          /* Check write permission via cached metadata */
          if (g_cache_manager.enabled) {
            int perm = cache_check_write_permission(&g_cache_manager, filepath,
                                                     getuid(), getgid());
            if (perm == 0) {
              log_all(LOG_WARNING, "Write permission denied for: %s", filepath);
              const char *err = "ERROR: Permission denied\n";
              send(client_sock, err, strlen(err), 0);
              continue;
            }

            /* Check for version conflicts before writing.
               Only enforce CAS when the client provided a version.
               On STALE we DO NOT discard the client's data: we accept
               it but redirect the write to a conflict file under
               <storage_dir>/.nasfs/conflicts/<name>.v<ver>.<ts>.conflict
               so a human / merge tool can resolve it later.  This
               trades silent reject for explicit "git stash"-like
               preservation. */
            if (client_version != 0) {
              char ck[PATH_MAX + 32];
              snprintf(ck, sizeof(ck), "%s:0", filepath);
              cache_conflict_t conflict = cache_check_conflict(
                  &g_cache_manager, ck, client_version);
              if (conflict == CACHE_CONFLICT_STALE) {
                /* Build conflict directory path */
                char conflict_dir[PATH_MAX];
                if (config->storage_dir)
                  snprintf(conflict_dir, sizeof(conflict_dir),
                           "%s/.nasfs/conflicts", config->storage_dir);
                else
                  snprintf(conflict_dir, sizeof(conflict_dir),
                           ".nasfs/conflicts");
                /* mkdir -p .nasfs && mkdir -p .nasfs/conflicts */
                char nasfs_dir[PATH_MAX];
                if (config->storage_dir)
                  snprintf(nasfs_dir, sizeof(nasfs_dir),
                           "%s/.nasfs", config->storage_dir);
                else
                  snprintf(nasfs_dir, sizeof(nasfs_dir), ".nasfs");
                mkdir(nasfs_dir, 0755);
                mkdir(conflict_dir, 0755);

                /* Sanitize filename: replace '/' with '_' for the
                   flat conflict directory */
                char flat_name[PATH_MAX];
                strncpy(flat_name, filepath, sizeof(flat_name) - 1);
                flat_name[sizeof(flat_name) - 1] = '\0';
                for (char *p = flat_name; *p; p++)
                  if (*p == '/') *p = '_';

                /* Compose the conflict file path with timestamp */
                char redirected[PATH_MAX];
                long long ts = (long long)time(NULL);
                snprintf(redirected, sizeof(redirected),
                         "%s/%s.v%llu.%lld.conflict",
                         conflict_dir, flat_name,
                         (unsigned long long)client_version, ts);

                log_all(LOG_WARNING,
                        "STALE write for %s (client_v=%llu) -- "
                        "redirecting to conflict file: %s",
                        filepath,
                        (unsigned long long)client_version,
                        redirected);

                /* Tell the client the upload was accepted but stashed.
                   The client may then prompt the user to resolve. */
                char notice[PATH_MAX + 64];
                snprintf(notice, sizeof(notice),
                         "CONFLICT %s\n", redirected);
                send(client_sock, notice, strlen(notice), 0);

                /* Replace full_path so the rest of PUT writes the
                   data into the conflict file, not the original. */
                strncpy(full_path, redirected, sizeof(full_path) - 1);
                full_path[sizeof(full_path) - 1] = '\0';
                /* Skip the normal full_path computation block below */
                goto put_open_file;
              }
            }
          }

          /* Build full path using config->storage_dir */
          if (config->storage_dir) {
            snprintf(full_path, sizeof(full_path), "%s/%s", config->storage_dir,
                     filepath);
            log_all(LOG_DEBUG, "Full path: %s", full_path);
          } else {
            strncpy(full_path, filepath, sizeof(full_path) - 1);
            full_path[sizeof(full_path) - 1] = '\0';
            log_all(LOG_WARNING, "FileDir not set, using relative path: %s",
                    full_path);
          }

put_open_file:;
          /* Log directory information */
          char dir_path[PATH_MAX];
          strncpy(dir_path, full_path, sizeof(dir_path) - 1);
          dir_path[sizeof(dir_path) - 1] = '\0';

          char *dir_slash = strrchr(dir_path, '/');
          if (dir_slash) {
            *dir_slash = '\0';
            log_all(LOG_DEBUG, "Directory path: %s", dir_path);

            /* Check if directory exists */
            struct stat st;
            if (stat(dir_path, &st) == 0 && S_ISDIR(st.st_mode)) {
              log_all(LOG_DEBUG, "Directory exists with permissions: %o",
                      st.st_mode & 0777);
            } else {
              log_all(LOG_WARNING,
                      "Directory does not exist or is not accessible: %s",
                      dir_path);
            }
          }

          /* Create directories if they don't exist */
          char *last_slash = strrchr(full_path, '/');
          if (last_slash) {
            *last_slash = '\0';
            /* Create directories recursively with mode 0755 */
            char *p = full_path;
            while ((p = strchr(p + 1, '/'))) {
              *p = '\0';
              int mkdir_result = mkdir(full_path, 0755);
              log_all(LOG_DEBUG,
                      "Creating directory: %s (result: %d, errno: %s)",
                      full_path, mkdir_result,
                      mkdir_result < 0 ? strerror(errno) : "success");
              *p = '/';
            }
            int mkdir_result = mkdir(full_path, 0755);
            log_all(LOG_DEBUG,
                    "Creating final directory: %s (result: %d, errno: %s)",
                    full_path, mkdir_result,
                    mkdir_result < 0 ? strerror(errno) : "success");
            *last_slash = '/';
          }

          log_all(LOG_DEBUG, "Attempting to create file: %s", full_path);
          FILE *file = fopen(full_path, "wb");

          if (file == NULL) {
            log_all(LOG_ERROR, "Failed to create file: %s - Error: %s",
                    full_path, strerror(errno));

            /* Check file path permissions */
            char parent_dir[PATH_MAX];
            char *last_dir_slash = strrchr(full_path, '/');
            if (last_dir_slash) {
              strncpy(parent_dir, full_path, last_dir_slash - full_path);
              parent_dir[last_dir_slash - full_path] = '\0';

              struct stat st;
              if (stat(parent_dir, &st) == 0) {
                log_all(LOG_DEBUG,
                        "Parent directory %s exists with permissions: %o",
                        parent_dir, st.st_mode & 0777);
              } else {
                log_all(
                    LOG_ERROR,
                    "Parent directory %s does not exist or not accessible: %s",
                    parent_dir, strerror(errno));
              }
            }
          }

          if (file) {
            /* Send READY to client */
            const char *ready_response = "READY\n";
            send(client_sock, ready_response, strlen(ready_response), 0);

            /* Read data from client and write to file */
            char file_buffer[BUFFER_SIZE];
            size_t total_received = 0;
            ssize_t bytes_read;
            size_t last_progress = 0;

            while (total_received < filesize) {
              size_t to_read = BUFFER_SIZE;
              if (filesize - total_received < BUFFER_SIZE)
                to_read = filesize - total_received;

              bytes_read = recv(client_sock, file_buffer, to_read, 0);

              if (bytes_read <= 0) {
                if (bytes_read == 0) {
                  log_all(LOG_WARNING,
                          "Client closed connection before finishing upload");
                } else {
                  log_all(LOG_ERROR, "Error receiving file data: %s",
                          strerror(errno));
                }
                break;
              }

              size_t bytes_written = fwrite(file_buffer, 1, bytes_read, file);
              if (bytes_written != bytes_read) {
                log_all(LOG_ERROR, "Error writing to file: %s",
                        strerror(errno));
                break;
              }

              total_received += bytes_read;

              /* Log progress for large files */
              if (filesize > 1048576 &&
                  (total_received - last_progress) > 1048576) {
                log_all(LOG_DEBUG, "Received %zu/%ld bytes (%.1f%%)",
                        total_received, filesize,
                        (double)total_received / filesize * 100);
                last_progress = total_received;
              }
            }

            fclose(file);

            if (total_received == filesize) {
              log_all(LOG_INFO, "Successfully received file: %s (%zu bytes)",
                      filepath, total_received);

              /* Invalidate cache entries for this file on write */
              if (g_cache_manager.enabled) {
                int inv = cache_invalidate_file(&g_cache_manager, filepath);
                log_all(LOG_INFO,
                        "Cache invalidated %d entries for written file: %s",
                        inv, filepath);

                /* Notify other clients about this file change */
                int notified = cache_sync_notify_write(&g_cache_manager,
                                                        cache_client_id,
                                                        filepath);
                if (notified > 0)
                  log_all(LOG_INFO,
                          "Sync: %d clients notified about write to %s",
                          notified, filepath);
              }

              const char *ok_response = "OK\n";
              send(client_sock, ok_response, strlen(ok_response), 0);
            } else {
              log_all(LOG_ERROR, "Incomplete file transfer: %zu/%ld bytes",
                      total_received, filesize);
              const char *error_response = "ERROR: Incomplete transfer\n";
              send(client_sock, error_response, strlen(error_response), 0);
              unlink(full_path);  // Delete incomplete file
            }
          } else {
            log_all(LOG_ERROR, "Failed to create file: %s (full path: %s): %s",
                    filepath, full_path, strerror(errno));
            const char *error_response = "ERROR: Failed to create file\n";
            send(client_sock, error_response, strlen(error_response), 0);
          }
        } else {
          log_all(LOG_WARNING, "PUT command with invalid parameters");
          const char *error_response = "ERROR: Invalid PUT parameters\n";
          send(client_sock, error_response, strlen(error_response), 0);
        }
      } else {
        /* Check if command starts with P, U, T and might be intended as PUT */
        if ((command[0] == 'P' || command[0] == 'p') &&
            (strlen(command) > 1 && (command[1] == 'U' || command[1] == 'u')) &&
            (strlen(command) > 2 && (command[2] == 'T' || command[2] == 't'))) {
          log_all(LOG_WARNING,
                  "Received possible PUT variant, trying to process as PUT");

          /* Try to process as PUT command */
          char *filepath = strtok(NULL, " \t\n\r");
          char *filesizeStr = strtok(NULL, " \t\n\r");

          if (filepath && filesizeStr) {
            /* Redirect to PUT command handling by re-running with corrected
             * command */
            log_all(LOG_INFO, "Treating '%s' as PUT command", command);

            /* Build full path using config->storage_dir */
            char full_path[PATH_MAX];
            if (config->storage_dir) {
              snprintf(full_path, sizeof(full_path), "%s/%s",
                       config->storage_dir, filepath);
              log_all(LOG_DEBUG, "Full path: %s", full_path);
            } else {
              strncpy(full_path, filepath, sizeof(full_path) - 1);
              full_path[sizeof(full_path) - 1] = '\0';
              log_all(LOG_WARNING, "FileDir not set, using relative path: %s",
                      full_path);
            }

            /* Continue with PUT command handling */
            long filesize = atol(filesizeStr);
            log_all(LOG_INFO, "Client wants to upload file: %s (%ld bytes)",
                    filepath, filesize);

            /* The rest of PUT handling... */
            FILE *file = fopen(full_path, "wb");
            if (file) {
              /* Send READY to client */
              const char *ready_response = "READY\n";
              send(client_sock, ready_response, strlen(ready_response), 0);

              /* Continue with existing PUT implementation... */
              char file_buffer[BUFFER_SIZE];
              size_t total_received = 0;
              ssize_t bytes_read;
              size_t last_progress = 0;

              while (total_received < filesize) {
                size_t to_read = BUFFER_SIZE;
                if (filesize - total_received < BUFFER_SIZE)
                  to_read = filesize - total_received;

                bytes_read = recv(client_sock, file_buffer, to_read, 0);

                if (bytes_read <= 0) {
                  if (bytes_read == 0) {
                    log_all(LOG_WARNING,
                            "Client closed connection before finishing upload");
                  } else {
                    log_all(LOG_ERROR, "Error receiving file data: %s",
                            strerror(errno));
                  }
                  break;
                }

                size_t bytes_written = fwrite(file_buffer, 1, bytes_read, file);
                if (bytes_written != bytes_read) {
                  log_all(LOG_ERROR, "Error writing to file: %s",
                          strerror(errno));
                  break;
                }

                total_received += bytes_read;

                /* Log progress for large files */
                if (filesize > 1048576 &&
                    (total_received - last_progress) > 1048576) {
                  log_all(LOG_DEBUG, "Received %zu/%ld bytes (%.1f%%)",
                          total_received, filesize,
                          (double)total_received / filesize * 100);
                  last_progress = total_received;
                }
              }

              fclose(file);

              if (total_received == filesize) {
                log_all(LOG_INFO, "Successfully received file: %s (%zu bytes)",
                        filepath, total_received);
                const char *ok_response = "OK\n";
                send(client_sock, ok_response, strlen(ok_response), 0);
              } else {
                log_all(LOG_ERROR, "Incomplete file transfer: %zu/%ld bytes",
                        total_received, filesize);
                const char *error_response = "ERROR: Incomplete transfer\n";
                send(client_sock, error_response, strlen(error_response), 0);
                unlink(full_path);  // Delete incomplete file
              }
            } else {
              log_all(LOG_ERROR,
                      "Failed to create file: %s (full path: %s): %s", filepath,
                      full_path, strerror(errno));
              const char *error_response = "ERROR: Failed to create file\n";
              send(client_sock, error_response, strlen(error_response), 0);
            }
            continue;  // Skip the error message below
          }
        }

        log_all(LOG_WARNING, "Unknown command received: '%s'", command);
        log_all(LOG_DEBUG, "Command length: %zu bytes", strlen(command));
        log_all(LOG_DEBUG, "Command in hex:");
        for (size_t i = 0; i < strlen(command); i++) {
          log_all(LOG_DEBUG, "[%zu]: %02X (%c)", i, command[i],
                  isprint(command[i]) ? command[i] : '.');
        }
        log_all(LOG_DEBUG, "Expected 'PUT' in hex: %02X %02X %02X", 'P', 'U',
                'T');

        const char *response_error = "ERROR: Unknown command\n";
        send(client_sock, response_error, strlen(response_error), 0);
      }
    }
  }

  /* Unregister client session from cache sync */
  if (g_cache_manager.enabled && cache_client_id >= 0)
    cache_sync_unregister_client(&g_cache_manager, cache_client_id);

  close(client_sock);
  log_all(LOG_INFO, "Connection closed");

  pthread_detach(pthread_self());
  pthread_exit(NULL);
}
