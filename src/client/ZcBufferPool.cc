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

#include "client/ZcBufferPool.h"

#include <algorithm>
#include <limits>
#include <mutex>

#include "common/perf_counters.h"
#include "include/buffer_raw.h"
#include "include/ceph_assert.h"
#include "include/compat.h"

namespace ceph {

namespace {

size_t next_power_of_two(size_t n)
{
  if (n == 0) {
    return 0;
  }
  size_t b = CEPH_PAGE_SIZE;
  while (b < n) {
    if (b > (std::numeric_limits<size_t>::max() / 2)) {
      return std::numeric_limits<size_t>::max();
    }
    b <<= 1;
  }
  return b;
}

size_t freelist_capacity_slots(uint64_t max_bytes)
{
  // One slot per page of budget (or a fixed ceiling when unlimited).
  constexpr size_t k_default_slots = 1u << 16;
  constexpr size_t k_min_slots = 64;
  if (max_bytes == 0) {
    return k_default_slots;
  }
  const size_t slots = static_cast<size_t>(max_bytes / CEPH_PAGE_SIZE);
  return std::max(k_min_slots, slots);
}

} // namespace

class ZcBufferPool::pooled_raw : public buffer::raw {
  std::shared_ptr<ZcBufferPool> pool;

public:
  pooled_raw(char* p, unsigned capacity, std::shared_ptr<ZcBufferPool> pool)
    : buffer::raw(p, capacity), pool(std::move(pool))
  {}

  ~pooled_raw() override
  {
    if (pool) {
      pool->release(data, len);
    } else {
      aligned_free(data);
    }
    data = nullptr;
  }
};

ZcBufferPool::ZcBufferPool(uint64_t max_bytes, uint64_t max_cached_bytes)
  : max_bytes_(max_bytes), max_cached_bytes_(max_cached_bytes)
{
  const size_t slots = freelist_capacity_slots(max_bytes);
  for (unsigned i = 0; i < NUM_BUCKETS; ++i) {
    freelists_[i] = std::make_unique<freelist_t>(slots);
  }
}

ZcBufferPool::~ZcBufferPool()
{
  for (unsigned i = 0; i < NUM_BUCKETS; ++i) {
    if (!freelists_[i]) {
      continue;
    }
    void* p = nullptr;
    while (freelists_[i]->pop(p)) {
      aligned_free(p);
    }
  }
  cached_bytes_.store(0, std::memory_order_relaxed);
  live_bytes_.store(in_use_bytes_.load(std::memory_order_relaxed),
                    std::memory_order_relaxed);
}

void ZcBufferPool::bind_logger(PerfCounters* logger, PerfIds ids)
{
  ids_ = ids;
  logger_.store(logger, std::memory_order_release);
  refresh_gauges();
}

void ZcBufferPool::set_limits(uint64_t max_bytes, uint64_t max_cached_bytes)
{
  max_bytes_.store(max_bytes, std::memory_order_relaxed);
  max_cached_bytes_.store(max_cached_bytes, std::memory_order_relaxed);
}

size_t ZcBufferPool::bucket_size(size_t len)
{
  return next_power_of_two(len);
}

int ZcBufferPool::bucket_index(size_t capacity)
{
  if (capacity < CEPH_PAGE_SIZE || (capacity % CEPH_PAGE_SIZE) != 0) {
    return -1;
  }
  const size_t pages = capacity / CEPH_PAGE_SIZE;
  if (pages == 0 || (pages & (pages - 1)) != 0) {
    return -1;
  }
  const unsigned idx = static_cast<unsigned>(__builtin_ctzll(pages));
  if (idx >= NUM_BUCKETS) {
    return -1;
  }
  return static_cast<int>(idx);
}

void ZcBufferPool::refresh_gauges()
{
  PerfCounters* logger = logger_.load(std::memory_order_acquire);
  if (!logger) {
    return;
  }
  if (ids_.in_use_bytes >= 0) {
    logger->set(ids_.in_use_bytes,
                in_use_bytes_.load(std::memory_order_relaxed));
  }
  if (ids_.cached_bytes >= 0) {
    logger->set(ids_.cached_bytes,
                cached_bytes_.load(std::memory_order_relaxed));
  }
}

void ZcBufferPool::free_to_os(char* data, size_t capacity)
{
  in_use_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
  live_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
  free_os_.fetch_add(1, std::memory_order_relaxed);
  PerfCounters* logger = logger_.load(std::memory_order_acquire);
  if (logger && ids_.free_os >= 0) {
    logger->inc(ids_.free_os);
  }
  refresh_gauges();
  aligned_free(data);
}

ceph::unique_leakable_ptr<buffer::raw> ZcBufferPool::acquire(size_t len)
{
  if (len == 0) {
    return nullptr;
  }
  const size_t capacity = bucket_size(len);
  const int idx = bucket_index(capacity);
  if (idx < 0) {
    return nullptr;
  }

  void* slot = nullptr;
  if (freelists_[idx]->pop(slot)) {
    cached_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
    in_use_bytes_.fetch_add(capacity, std::memory_order_relaxed);
    hits_.fetch_add(1, std::memory_order_relaxed);
    PerfCounters* logger = logger_.load(std::memory_order_acquire);
    if (logger && ids_.hit >= 0) {
      logger->inc(ids_.hit);
    }
    refresh_gauges();
    return ceph::unique_leakable_ptr<buffer::raw>(
        new pooled_raw(static_cast<char*>(slot),
                       static_cast<unsigned>(capacity), shared_from_this()));
  }

  // Reserve against live_bytes before posix_memalign.
  const uint64_t max_b = max_bytes_.load(std::memory_order_relaxed);
  uint64_t live = live_bytes_.load(std::memory_order_relaxed);
  for (;;) {
    if (max_b > 0 && (capacity > max_b || live > max_b - capacity)) {
      return nullptr;
    }
    if (live_bytes_.compare_exchange_weak(live, live + capacity,
                                          std::memory_order_relaxed)) {
      break;
    }
  }

  char* data = nullptr;
  int r = ::posix_memalign(reinterpret_cast<void**>(&data), CEPH_PAGE_SIZE,
                           capacity);
  if (r != 0 || data == nullptr) {
    live_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
    return nullptr;
  }
  in_use_bytes_.fetch_add(capacity, std::memory_order_relaxed);
  misses_.fetch_add(1, std::memory_order_relaxed);
  PerfCounters* logger = logger_.load(std::memory_order_acquire);
  if (logger && ids_.miss >= 0) {
    logger->inc(ids_.miss);
  }
  refresh_gauges();
  return ceph::unique_leakable_ptr<buffer::raw>(
      new pooled_raw(data, static_cast<unsigned>(capacity),
                     shared_from_this()));
}

void ZcBufferPool::note_fallback()
{
  fallbacks_.fetch_add(1, std::memory_order_relaxed);
  PerfCounters* logger = logger_.load(std::memory_order_acquire);
  if (logger && ids_.fallback >= 0) {
    logger->inc(ids_.fallback);
  }
}

ZcBufferPool::Stats ZcBufferPool::get_stats() const
{
  Stats s;
  s.in_use_bytes = in_use_bytes_.load(std::memory_order_relaxed);
  s.cached_bytes = cached_bytes_.load(std::memory_order_relaxed);
  s.max_bytes = max_bytes_.load(std::memory_order_relaxed);
  s.max_cached_bytes = max_cached_bytes_.load(std::memory_order_relaxed);
  s.hits = hits_.load(std::memory_order_relaxed);
  s.misses = misses_.load(std::memory_order_relaxed);
  s.fallbacks = fallbacks_.load(std::memory_order_relaxed);
  s.free_os = free_os_.load(std::memory_order_relaxed);
  return s;
}

void ZcBufferPool::release(char* data, size_t capacity)
{
  ceph_assert(data != nullptr);
  ceph_assert(capacity > 0);

  const int idx = bucket_index(capacity);
  const uint64_t max_cached =
      max_cached_bytes_.load(std::memory_order_relaxed);

  if (idx < 0 || max_cached == 0) {
    free_to_os(data, capacity);
    return;
  }

  // Reserve cache budget, then push; undo + OS-free on push failure.
  uint64_t cached = cached_bytes_.load(std::memory_order_relaxed);
  for (;;) {
    if (capacity > max_cached || cached > max_cached - capacity) {
      free_to_os(data, capacity);
      return;
    }
    if (cached_bytes_.compare_exchange_weak(cached, cached + capacity,
                                            std::memory_order_relaxed)) {
      break;
    }
  }

  if (!freelists_[idx]->push(data)) {
    cached_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
    free_to_os(data, capacity);
    return;
  }

  in_use_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
  refresh_gauges();
}

namespace {

std::mutex g_configure_lock;
std::atomic<std::shared_ptr<ZcBufferPool>> g_zc_pool{nullptr};
PerfCounters* g_zc_pool_logger = nullptr;

} // namespace

std::shared_ptr<ZcBufferPool> zc_buffer_pool_get()
{
  return g_zc_pool.load(std::memory_order_acquire);
}

void zc_buffer_pool_configure(bool enabled, uint64_t max_bytes,
                              uint64_t max_cached_bytes, PerfCounters* logger,
                              ZcBufferPool::PerfIds ids)
{
  std::lock_guard l(g_configure_lock);
  if (!enabled) {
    auto cur = g_zc_pool.load(std::memory_order_relaxed);
    if (cur) {
      cur->bind_logger(nullptr, {});
      g_zc_pool.store(nullptr, std::memory_order_release);
    }
    g_zc_pool_logger = nullptr;
    return;
  }

  auto cur = g_zc_pool.load(std::memory_order_relaxed);
  if (!cur) {
    cur = std::make_shared<ZcBufferPool>(max_bytes, max_cached_bytes);
    g_zc_pool.store(cur, std::memory_order_release);
  } else {
    cur->set_limits(max_bytes, max_cached_bytes);
  }
  if (logger) {
    cur->bind_logger(logger, ids);
    g_zc_pool_logger = logger;
  }
}

void zc_buffer_pool_unbind_logger(PerfCounters* logger)
{
  std::lock_guard l(g_configure_lock);
  auto cur = g_zc_pool.load(std::memory_order_relaxed);
  if (!cur || g_zc_pool_logger != logger) {
    return;
  }
  cur->bind_logger(nullptr, {});
  g_zc_pool_logger = nullptr;
}

} // namespace ceph
