// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_METASESSION_H
#define CEPH_CLIENT_METASESSION_H

#include <utility>

#include "include/types.h"
#include "include/utime.h"
#include "include/xlist.h"
#include "common/reentrant_lock.h"
#include "mds/MDSMap.h"
#include "mds/mdstypes.h"
#include "messages/MClientCapRelease.h"

struct Cap;
struct Inode;
struct CapSnap;
struct MetaRequest;
class Context;

struct MetaSession {
  mutable ceph::ReentrantLock session_lock =
    ceph::make_reentrant("MetaSession::session_lock", false);
  mds_rank_t mds_num;
  ConnectionRef con;
  version_t seq = 0;
  uint64_t cap_gen = 0;
  utime_t cap_ttl, last_cap_renew_request;
  uint64_t cap_renew_seq = 0;
  entity_addrvec_t addrs;
  feature_bitset_t mds_features;
  feature_bitset_t mds_metric_flags;

  enum {
    STATE_NEW, // Unused
    STATE_OPENING,
    STATE_OPEN,
    STATE_CLOSING,
    STATE_CLOSED,
    STATE_STALE,
    STATE_REJECTED,
  } state = STATE_OPENING;

  enum {
    RECLAIM_NULL,
    RECLAIMING,
    RECLAIM_OK,
    RECLAIM_FAIL,
  } reclaim_state = RECLAIM_NULL;

  int mds_state = MDSMap::STATE_NULL;
  bool readonly = false;

  std::vector<Context*> waiting_for_open;
  // MDS pushes received before the session OPEN reply; see
  // Client::maybe_defer_mds_msg().
  std::vector<MessageConstRef> deferred_msgs;

  xlist<Cap*> caps;
  // dirty_list keeps all the dirty inodes before flushing in current session.
  xlist<Inode*> dirty_list;
  xlist<Inode*> flushing_caps;
  xlist<MetaRequest*> requests;
  xlist<MetaRequest*> unsafe_requests;
  std::set<ceph_tid_t> flushing_caps_tids;

  ceph::ref_t<MClientCapRelease> release;

  MetaSession(mds_rank_t mds_num, ConnectionRef con, const entity_addrvec_t& addrs)
    : mds_num(mds_num), con(con), addrs(addrs) {
  }
  ~MetaSession() {
    ceph_assert(caps.empty());
    ceph_assert(dirty_list.empty());
    ceph_assert(flushing_caps.empty());
    ceph_assert(requests.empty());
    ceph_assert(unsafe_requests.empty());
  }

  template <typename Func>
  decltype(auto) with_caps_list(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(caps);
  }

  template <typename Func>
  decltype(auto) with_dirty_list(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(dirty_list);
  }

  template <typename Func>
  decltype(auto) with_flushing_caps(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(flushing_caps);
  }

  template <typename Func>
  decltype(auto) with_flushing_caps_tids(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(flushing_caps_tids);
  }

  template <typename Func>
  decltype(auto) with_requests(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(requests);
  }

  template <typename Func>
  decltype(auto) with_unsafe_requests(Func&& func) {
    std::unique_lock lock(session_lock);
    return std::forward<Func>(func)(unsafe_requests);
  }

  // cap_gen / cap_ttl / cap_renew_seq are protected by session_lock.
  bool cap_lease_valid(uint64_t gen) const {
    std::scoped_lock lock(session_lock);
    return gen <= cap_gen && ceph_clock_now() < cap_ttl;
  }

  const char *get_state_name() const;

  void dump(Formatter *f, bool cap_dump=false) const;

  void enqueue_cap_release(inodeno_t ino, uint64_t cap_id, ceph_seq_t iseq,
      ceph_seq_t mseq, epoch_t osd_barrier);
};

using MetaSessionRef = std::shared_ptr<MetaSession>;
#endif
