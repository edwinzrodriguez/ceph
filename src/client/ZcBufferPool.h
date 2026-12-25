// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM Corporation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>

#include <boost/lockfree/queue.hpp>

#include "include/buffer.h"

class PerfCounters;

namespace ceph {

/**
 * Page-aligned buffer pool for ZeroCopyClient::alloc_buffers (Allocated path).
 *
 * Process-global: NFS-Ganesha allocates WRITE buffers before the export /
 * cmount is known. Configure via zc_buffer_pool_configure() / the C API
 * ceph_buffer_pool_configure().
 *
 * Acquire/release are lock-free: per-bucket boost::lockfree freelists and
 * atomic byte counters. Slabs round up to the next power-of-two >=
 * CEPH_PAGE_SIZE. Growth stops at max_bytes (0 = no cap); callers fall back
 * to create_page_aligned when acquire returns nullptr. max_cached_bytes of 0
 * means never retain idle slabs.
 *
 * Lifetime: each outstanding pooled raw holds a shared_ptr so ObjectCacher /
 * Objecter may drop refs after configure(false) clears the global handle.
 */
class ZcBufferPool : public std::enable_shared_from_this<ZcBufferPool> {
public:
  /// PAGE<<0 .. PAGE<<(NUM_BUCKETS-1); on 4KiB pages up to 128MiB.
  static constexpr unsigned NUM_BUCKETS = 16;

  struct PerfIds {
    int hit = -1;
    int miss = -1;
    int fallback = -1;
    int free_os = -1;
    int in_use_bytes = -1;
    int cached_bytes = -1;
  };

  /// Snapshot for C API / Ganesha reporting (lock-free atomics).
  struct Stats {
    uint64_t in_use_bytes = 0;
    uint64_t cached_bytes = 0;
    uint64_t max_bytes = 0; ///< 0 = unlimited growth
    uint64_t max_cached_bytes = 0; ///< 0 = never retain idle slabs
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t fallbacks = 0;
    uint64_t free_os = 0;
  };

  ZcBufferPool(uint64_t max_bytes, uint64_t max_cached_bytes);
  ~ZcBufferPool();

  ZcBufferPool(const ZcBufferPool&) = delete;
  ZcBufferPool& operator=(const ZcBufferPool&) = delete;

  void bind_logger(PerfCounters* logger, PerfIds ids);
  void set_limits(uint64_t max_bytes, uint64_t max_cached_bytes);

  /// Round @p len up to the pool bucket capacity (0 if @p len is 0).
  static size_t bucket_size(size_t len);
  /// Index into freelists[], or -1 if @p capacity is not a pooled size.
  static int bucket_index(size_t capacity);

  /**
   * Pop or grow a page-aligned raw of capacity >= @p len.
   * @return nullptr when the pool cannot grow further (caller falls back).
   * Callers must ptr.set_length(len) for the requested WRITE size.
   */
  ceph::unique_leakable_ptr<buffer::raw> acquire(size_t len);

  void note_fallback();
  Stats get_stats() const;

  uint64_t in_use_bytes() const
  {
    return in_use_bytes_.load(std::memory_order_relaxed);
  }
  uint64_t cached_bytes() const
  {
    return cached_bytes_.load(std::memory_order_relaxed);
  }

private:
  class pooled_raw;
  using freelist_t = boost::lockfree::queue<void*>;

  void release(char* data, size_t capacity);
  void refresh_gauges();
  void free_to_os(char* data, size_t capacity);

  std::unique_ptr<freelist_t> freelists_[NUM_BUCKETS];

  std::atomic<uint64_t> max_bytes_{0};
  std::atomic<uint64_t> max_cached_bytes_{0};
  /// in_use + cached; used for max_bytes budgeting.
  std::atomic<uint64_t> live_bytes_{0};
  std::atomic<uint64_t> in_use_bytes_{0};
  std::atomic<uint64_t> cached_bytes_{0};
  std::atomic<uint64_t> hits_{0};
  std::atomic<uint64_t> misses_{0};
  std::atomic<uint64_t> fallbacks_{0};
  std::atomic<uint64_t> free_os_{0};

  std::atomic<PerfCounters*> logger_{nullptr};
  PerfIds ids_;
};

std::shared_ptr<ZcBufferPool> zc_buffer_pool_get();

/**
 * Create/update or tear down the process-global ZC buffer pool.
 * @p enabled false drops the global handle (outstanding raws keep their
 * shared_ptr). @p logger may be nullptr.
 */
void zc_buffer_pool_configure(bool enabled, uint64_t max_bytes,
                              uint64_t max_cached_bytes, PerfCounters* logger,
                              ZcBufferPool::PerfIds ids);

void zc_buffer_pool_unbind_logger(PerfCounters* logger);

} // namespace ceph
