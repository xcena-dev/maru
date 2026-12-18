/* SPDX-License-Identifier: Apache-2.0 */
/* Copyright 2026 XCENA Inc. */
/**
 * @file allocator_plugin.h
 * @brief ABI of an allocator plugin for the Maru resource manager.
 *
 * An allocator plugin gives the resource manager (RM) memory from an allocator
 * outside Maru, one chunk at a time, as a file descriptor. At startup the RM
 * looks for plugins in its configured library directory. It uses probe()
 * to find an installed backing allocator and calls open() on the selected
 * plugin. Each chunk becomes an FD region. Processes map it using the fd
 * from MAP_HOLD or, for node regions, NODE_HOLD on the RM's Unix socket.
 *
 * The RM loads the checked plugin file through /proc/self/fd/N. In the
 * plugin's RUNPATH, $ORIGIN resolves to /proc/self/fd. Install shared
 * dependencies on the system library search path or link them into the
 * plugin.
 *
 * The RM makes one call at a time per context, so a plugin need not be
 * thread-safe. It calls without holding its own locks, but release(),
 * status() and max_chunks() wait while allocate() runs, and the client that
 * StorageService uses (MaruShmClient) waits 10 seconds for a reply.
 * So each call that may reach the backing allocator returns within
 * MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS, also when the allocator does not
 * answer.
 */
#ifndef MARU_ALLOCATOR_PLUGIN_H
#define MARU_ALLOCATOR_PLUGIN_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MARU_ALLOCATOR_PLUGIN_ABI_VERSION 1u

/** The longest allocate(), status() and max_chunks() may take. */
#define MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS 5u

/** A chunk the plugin granted. */
typedef struct maru_chunk {
  /** The plugin's ID for release(). Never reused while the context is open,
   *  across reconnections to the backing allocator too. */
  uint64_t id;
  /** Bytes; at least the size asked for. */
  uint64_t size;
  /** Maps the chunk with mmap(MAP_SHARED) at offset 0 for size bytes.
   *  The caller owns it. The chunk's bytes stay valid while this fd, a copy
   *  of it or a mapping exists, even after the plugin loses its connection
   *  to the backing allocator or the allocator restarts. The RM hands out
   *  copies of it until it calls release(). */
  int fd;
} maru_chunk;

typedef struct maru_allocator_plugin_ops {
  /** MARU_ALLOCATOR_PLUGIN_ABI_VERSION. */
  uint32_t abi_version;
  /** sizeof(maru_allocator_plugin_ops) in the plugin's build. */
  uint32_t struct_size;

  /**
   * Check config and create a context.
   *
   * Does no I/O to the backing allocator: the RM has to start while that
   * allocator is still starting or restarting.
   *
   * @param config Plugin-specific override from `--allocator-plugin-config`.
   *               An empty string asks the plugin to use its own settings.
   * @return 0, or -errno; the RM then refuses to start.
   */
  int (*open)(const char *config, void **ctx);

  /** End the context. Chunks still granted go back as by release(). */
  void (*close)(void *ctx);

  /**
   * Grant one chunk of at least size bytes, connecting to the backing
   * allocator first if needed. Give up with -EAGAIN when the allocator does
   * not answer within MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS. A chunk the
   * allocator may have granted to a request given up must not stay charged:
   * the plugin takes it back, for example by ending that connection.
   *
   * @return 0 with *out filled, or
   *  - -EAGAIN: nothing is ready now, or the backing allocator cannot be
   *    reached; a later call may succeed
   *  - -ENOMEM: no capacity left
   *  - -EINVAL: the size, or another condition of the request, cannot be met
   *  - -ENODEV: there is no pool to allocate from
   *  - -EIO: any other failure
   */
  int (*allocate)(void *ctx, uint64_t size, maru_chunk *out);

  /**
   * Give a chunk back. Returns at once; the RM has already closed its fd.
   *
   * While any other fd or mapping of the chunk exists, its bytes must not
   * be given to anyone else. Finishing the return later is the plugin's
   * job.
   *
   * id may come from a connection to the backing allocator that has since
   * ended. Then release() drops only what the plugin still holds for that
   * chunk, never a chunk granted since.
   */
  void (*release)(void *ctx, uint64_t id);

  /**
   * Write key=value lines for `maru-rm-ctl status`, each ending in '\n'.
   *
   * Writes at most len bytes, NUL-terminated when len > 0, and returns the
   * length the whole text needs without the NUL, as snprintf() does.
   * Before the first connection to the backing allocator, or when the
   * allocator does not answer in time, it reports `state=down`.
   */
  size_t (*status)(void *ctx, char *buf, size_t len);

  /**
   * The most chunks it could grant, which the RM checks against its open
   * file limit; 0 when not known (e.g. never connected, or no answer in
   * time).
   */
  uint64_t (*max_chunks)(void *ctx);

  /**
   * Check whether the backing allocator is installed on this host. May read
   * local installation metadata. Do not connect to the allocator or check
   * whether it is running.
   *
   * @return 1 if installed, 0 if absent, or -errno if the check failed.
   */
  int (*probe)(void);

  /** For re-attaching chunks after an RM restart. NULL in version 1. */
  void *reserved[4];
} maru_allocator_plugin_ops;

/**
 * The one symbol the RM looks up.
 *
 * @return the plugin's operations, valid until the plugin is unloaded.
 */
const maru_allocator_plugin_ops *maru_allocator_plugin_v1(void);

#ifdef __cplusplus
}
#endif

#endif /* MARU_ALLOCATOR_PLUGIN_H */
