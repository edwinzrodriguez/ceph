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

#include <cstring>
#include <memory>
#include <vector>

#include "client/ZcBufferPool.h"
#include "client/ZeroCopyClient.h"
#include "gtest/gtest.h"
#include "include/buffer.h"

TEST(ZcBufferPool, BucketSize)
{
  EXPECT_EQ(0u, ceph::ZcBufferPool::bucket_size(0));
  EXPECT_EQ(CEPH_PAGE_SIZE, ceph::ZcBufferPool::bucket_size(1));
  EXPECT_EQ(CEPH_PAGE_SIZE, ceph::ZcBufferPool::bucket_size(CEPH_PAGE_SIZE));
  EXPECT_EQ(CEPH_PAGE_SIZE * 2,
            ceph::ZcBufferPool::bucket_size(CEPH_PAGE_SIZE + 1));
  EXPECT_EQ(1u << 22, ceph::ZcBufferPool::bucket_size(4u << 20)); // 4MiB
}

TEST(ZcBufferPool, HitAfterRelease)
{
  constexpr size_t len = 4096;
  auto pool = std::make_shared<ceph::ZcBufferPool>(1 << 20, 1 << 20);

  {
    auto raw = pool->acquire(len);
    ASSERT_NE(nullptr, raw);
    // bufferptr owns the raw (unique_leakable_ptr uses nop_delete).
    ceph::bufferptr p(std::move(raw));
    EXPECT_EQ(ceph::ZcBufferPool::bucket_size(len), p.raw_length());
    EXPECT_EQ(ceph::ZcBufferPool::bucket_size(len), pool->in_use_bytes());
    EXPECT_EQ(0u, pool->cached_bytes());
  }
  // Last ref dropped → cached.
  EXPECT_EQ(0u, pool->in_use_bytes());
  EXPECT_EQ(ceph::ZcBufferPool::bucket_size(len), pool->cached_bytes());

  auto raw2 = pool->acquire(len);
  ASSERT_NE(nullptr, raw2);
  ceph::bufferptr p2(std::move(raw2));
  EXPECT_EQ(ceph::ZcBufferPool::bucket_size(len), pool->in_use_bytes());
  EXPECT_EQ(0u, pool->cached_bytes());
}

TEST(ZcBufferPool, MaxBytesFallback)
{
  constexpr size_t len = 4096;
  const size_t bucket = ceph::ZcBufferPool::bucket_size(len);
  // Cap allows exactly one slab.
  auto pool = std::make_shared<ceph::ZcBufferPool>(bucket, bucket);

  auto raw_a = pool->acquire(len);
  ASSERT_NE(nullptr, raw_a);
  ceph::bufferptr a(std::move(raw_a));
  auto raw_b = pool->acquire(len);
  EXPECT_EQ(nullptr, raw_b); // at max, freelist empty
  a = ceph::bufferptr(); // drop last ref → cache
  // After release, freelist has one slab → acquire succeeds again.
  auto raw_c = pool->acquire(len);
  ASSERT_NE(nullptr, raw_c);
  ceph::bufferptr c(std::move(raw_c));
  (void)c;
}

TEST(ZcBufferPool, MaxCachedFreesToOs)
{
  constexpr size_t len = 4096;
  const size_t bucket = ceph::ZcBufferPool::bucket_size(len);
  // Allow two in-flight, but cache at most one.
  auto pool = std::make_shared<ceph::ZcBufferPool>(bucket * 2, bucket);

  std::vector<ceph::bufferptr> held;
  {
    auto r0 = pool->acquire(len);
    auto r1 = pool->acquire(len);
    ASSERT_NE(nullptr, r0);
    ASSERT_NE(nullptr, r1);
    held.emplace_back(std::move(r0));
    held.emplace_back(std::move(r1));
  }
  EXPECT_EQ(bucket * 2, pool->in_use_bytes());

  held.clear(); // both released
  // Only one may remain cached; the other freed to OS.
  EXPECT_EQ(0u, pool->in_use_bytes());
  EXPECT_EQ(bucket, pool->cached_bytes());
}

TEST(ZcBufferPool, AllocBuffersViaZeroCopyClient)
{
  // Ensure global pool is off so this path uses create_page_aligned.
  ceph::zc_buffer_pool_configure(false, 0, 0, nullptr, {});
  constexpr size_t len = 3000; // not power-of-two; exact length still.
  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, bl.length());
  ASSERT_EQ(1u, bl.get_num_buffers());
  EXPECT_TRUE(bl.is_page_aligned());
  std::memset(bl.c_str(), 0x5a, len);
}

TEST(ZcBufferPool, GlobalConfigureAndAlloc)
{
  constexpr size_t len = 4096;
  const size_t bucket = ceph::ZcBufferPool::bucket_size(len);
  ceph::zc_buffer_pool_configure(true, bucket * 4, bucket * 2, nullptr, {});

  auto bl = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, bl.length());
  auto pool = ceph::zc_buffer_pool_get();
  ASSERT_NE(nullptr, pool);
  EXPECT_EQ(bucket, pool->in_use_bytes());
  bl.clear();
  EXPECT_EQ(bucket, pool->cached_bytes());

  // Outstanding buffer survives disable; new allocs miss the pool.
  auto held = ceph::ZeroCopyClient::alloc_buffers(len);
  ASSERT_EQ(len, held.length());
  ceph::zc_buffer_pool_configure(false, 0, 0, nullptr, {});
  EXPECT_EQ(nullptr, ceph::zc_buffer_pool_get());
  held.clear(); // release into the retired pool instance (no UAF)
}

TEST(ZcBufferPool, GetStats)
{
  constexpr size_t len = 4096;
  const size_t bucket = ceph::ZcBufferPool::bucket_size(len);
  auto pool = std::make_shared<ceph::ZcBufferPool>(bucket * 2, bucket);

  {
    auto raw = pool->acquire(len);
    ASSERT_NE(nullptr, raw);
    ceph::bufferptr p(std::move(raw));
    auto s = pool->get_stats();
    EXPECT_EQ(bucket, s.in_use_bytes);
    EXPECT_EQ(0u, s.cached_bytes);
    EXPECT_EQ(bucket * 2, s.max_bytes);
    EXPECT_EQ(bucket, s.max_cached_bytes);
    EXPECT_EQ(0u, s.hits);
    EXPECT_EQ(1u, s.misses);
    EXPECT_EQ(0u, s.fallbacks);
  }
  auto s2 = pool->get_stats();
  EXPECT_EQ(0u, s2.in_use_bytes);
  EXPECT_EQ(bucket, s2.cached_bytes);

  {
    auto raw = pool->acquire(len);
    ASSERT_NE(nullptr, raw);
    ceph::bufferptr p(std::move(raw));
  }
  EXPECT_EQ(1u, pool->get_stats().hits);

  pool->note_fallback();
  EXPECT_EQ(1u, pool->get_stats().fallbacks);
}
