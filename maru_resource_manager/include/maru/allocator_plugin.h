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
 * plugin. Each chunk becomes an FD node region. Processes map it through
 * the fd that NODE_HOLD returns on the RM's Unix socket.
 *
 * The RM makes one call at a time per context, so a plugin need not be
 * thread-safe. allocate() may block; the RM calls it without holding its own
 * locks.
 */
#ifndef MARU_ALLOCATOR_PLUGIN_H
#define MARU_ALLOCATOR_PLUGIN_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MARU_ALLOCATOR_PLUGIN_ABI_VERSION 1u

/** A chunk the plugin granted. */
typedef struct maru_chunk {
  /** The plugin's ID for release(); unique among the context's live chunks.
   */
  uint64_t id;
  /** Bytes; at least the size asked for. */
  uint64_t size;
  /** Maps the chunk with mmap(MAP_SHARED) at offset 0 for size bytes.
   *  The caller owns it. */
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
   * allocator first if needed.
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
   */
  void (*release)(void *ctx, uint64_t id);

  /**
   * Write key=value lines for `maru-rm-ctl status`, each ending in '\n'.
   *
   * Writes at most len bytes, NUL-terminated when len > 0, and returns the
   * length the whole text needs without the NUL, as snprintf() does.
   * Before the first connection to the backing allocator it reports
   * `state=down`.
   */
  size_t (*status)(void *ctx, char *buf, size_t len);

  /**
   * The most chunks it could grant, which the RM checks against its open
   * file limit; 0 when not known yet (e.g. never connected).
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
