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

#include <sys/uio.h>

#include <cstdint>
#include <functional>

#include "include/buffer.h"
#include "include/fs_types.h"

class Client;
class Inode;
struct Fh;

namespace ceph {

/**
 * Result of a zero-copy ZeroCopyClient I/O completion.
 *
 * Ownership:
 * - On a successful read, @c data holds Ceph @c bufferlist pages (Objecter or
 *   ObjectCacher shares after optional FSCrypt decrypt). The caller owns @c data
 *   after the callback returns and must keep it alive for as long as any
 *   @c iovec view into it is used (e.g. until NFS/XDR send completes).
 *   Dropping the last @c bufferlist releases the underlying @c buffer::raw
 *   pages.
 * - On write completion, @c data is empty; write payload ownership was
 *   transferred into ZeroCopyClient at submit (see async_write).
 */
struct IoResult {
  int64_t result = 0; ///< bytes transferred, or -errno
  bufferlist data; ///< read payload; empty on write
};

/**
 * User I/O completion. Always delivered on Client::zerocopy_finisher — never
 * invoked inline on an OSD messenger worker or on objecter_finisher (so a
 * callback may call back into libcephfs / wait for caps without stalling
 * Objecter write completions that drop Fw/Fb).
 */
using IoCallback = std::function<void(IoResult&&)>;

/**
 * Provenance of a WRITE bufferlist for ObjectCacher routing.
 *
 * Unencrypted OC dirty path accepts only @c Allocated (Ceph-owned pages from
 * @c alloc_buffers / @c ceph_bufferlist_alloc). @c Borrowed never enters
 * ObjectCacher. @c Claimed is Filer-only when unencrypted; when FSCrypt
 * encrypts, the ciphertext list is Ceph-owned and may use ObjectCacher.
 */
enum class BufferOwnership {
  Allocated, ///< ceph_bufferlist_alloc / alloc_buffers
  Borrowed, ///< non-owning / static pages (Filer-only)
  Claimed, ///< caller-donated pages (Filer-only unless FSCrypt)
};

/**
 * Zero-copy async CephFS data plane (Ganesha-oriented).
 *
 * This API uses @c ceph::bufferlist as the unit of payload ownership. It does
 * not extend @c ceph_ll_io_info with zerocopy/release fields; callers that need
 * a C ABI should use the opaque @c ceph_bufferlist helpers in ceph_buffer.h.
 *
 * Data path: Filer→Objecter, or ObjectCacher when @c client_oc and the
 * appropriate FILE_CACHE / FILE_BUFFER caps are held. FSCrypt stays above the
 * sink: API bufferlists are plaintext; ObjectCacher/OSD hold ciphertext on
 * encrypted inodes. On encrypted inodes, @c async_write runs WriteEncMgr RMW
 * + @c encrypt_bl (allocates a ciphertext bufferlist — a copy) before the
 * sink; @c async_read expands to FSCrypt block bounds, reads ciphertext, then
 * @c decrypt_bl into one page-aligned plaintext buffer before the user
 * callback.
 * Concurrent @c async_write calls on one encrypted inode are serialized so
 * overlapping block RMWs cannot drop updates; plaintext writes stay concurrent.
 *
 * Write ownership rule: @c async_write consumes the caller's @c bufferlist at
 * submit (including empty payloads, which complete as 0 via the callback).
 * Use @c alloc_buffers for Ceph-owned pages the FSAL fills before submit
 * (required for unencrypted ObjectCacher dirty when @c client_oc is on).
 */
class ZeroCopyClient {
public:
  explicit ZeroCopyClient(Client* client);

  Client* get_client() const { return client; }

  /**
   * Page-aligned Ceph-owned buffers for upper-layer WRITE.
   * Caller fills via @c bufferlist_to_iovec (writable views), then passes the
   * list to @c async_write which consumes it. Single contiguous page-aligned
   * ptr so FSAL can map with one iovec under IOV_MAX.
   * Returns an empty list if @p len exceeds what @c buffer::create_page_aligned
   * can represent (@c unsigned max).
   *
   * Uses the process-global ZcBufferPool when @c client_zc_buffer_pool is
   * enabled (create_page_aligned fallback when the pool is empty at max).
   */
  static bufferlist alloc_buffers(size_t len);

  /**
   * Fill @p iov with views into @p bl segments (no byte copy).
   * @return number of iovecs written, 0 if @p bl is empty, or -ERANGE if
   *         @p bl has more non-empty segments than @p max_iov.
   * @p bl must outlive use of @p iov.
   */
  static int bufferlist_to_iovec(const bufferlist& bl, struct iovec* iov,
                                 int max_iov);

  /// Async read: on success, callback receives owned @c IoResult::data.
  int async_read(Fh* fh, uint64_t off, uint64_t len, IoCallback cb);

  /**
   * Async write: consumes @p data at submit (empty → callback with 0).
   * @p ownership selects ObjectCacher vs Filer for unencrypted payloads.
   */
  int async_write(Fh* fh, uint64_t off, bufferlist data,
                  BufferOwnership ownership, IoCallback cb, bool fsync = false,
                  bool syncdataonly = false);

  /// Sync wrappers for tests / non-async embeds (not the Ganesha hot path).
  int64_t read(Fh* fh, uint64_t off, uint64_t len, bufferlist* out);
  int64_t write(Fh* fh, uint64_t off, bufferlist data, bool fsync = false,
                BufferOwnership ownership = BufferOwnership::Allocated);

private:
  friend class C_ZC_Read;
  friend class C_ZC_Read_OC;
  friend class C_ZC_Write;
  friend class C_ZC_Fsync;

  Client* client;

  /// Deliver @p cb on objecter_finisher (never store ZeroCopyClient* in I/O ctxs —
  /// callers often construct a stack ZeroCopyClient for a single submit).
  static void queue_user_cb(Client* clnt, IoCallback cb, int64_t result,
                            bufferlist data);

  /// Refresh inline_data attr if unknown; -EOPNOTSUPP when still inlined.
  static int reject_if_inline_data(Client* client, Inode* in, Fh* fh);

  /// Shared submit path. @p fscrypt_gate_held is true when restarting a queued
  /// FSCrypt write that already owns Client::fscrypt_write_gates for the inode.
  /// @p ownership selects ObjectCacher vs Filer (see async_write).
  static int async_write_submit(Client* client, Fh* fh, uint64_t off,
                                bufferlist data, BufferOwnership ownership,
                                IoCallback cb, bool fsync, bool syncdataonly,
                                bool fscrypt_gate_held);
};

} // namespace ceph
