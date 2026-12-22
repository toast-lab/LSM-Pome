//  Pome I/O rate controller (Pome paper, HPDC'26, "I/O Rate Control for Smooth
//  Execution"): congestion detection and the congestion step k_cong.
//
//  The paper's rule: when both the WAL and the L0 write throughput drop to
//  about half of their upper bounds, halve the score of every L_i (i > 0)
//  until a lower bound is reached; restore by doubling when the congestion
//  alleviates; the L0 score is retained. Here "halve the scores k times" is
//  expressed as the eligibility threshold size/target >= 2^k (equivalent under
//  uniform scaling), with k_cong in [0, K] and lower bound 2^-K. The per-
//  version debt cap (VersionStorageInfo::PomeKCap) bounds k so the throttle
//  can never hold a pending-compaction-bytes write stall in place.
//
//  PomeRcStep is a pure function of the inputs and state so it can be unit
//  tested; DBImpl::PomeRcTick (db_impl_pome_rc.cc) gathers the inputs under
//  the DB mutex and applies the result to every column family.
#pragma once

#include <cstdint>

#include "env/io_posix.h"

namespace ROCKSDB_NAMESPACE {

struct PomeRcInputs {
  double dt_s = 1.0;            // seconds since the previous tick
  double r_wal = 0;             // WAL bytes/s (user bytes/s when WAL is off)
  bool l0_sample = false;       // a flush finished in this window
  double l0_sample_Bps = 0;     // its service rate, bytes per second of flush
  bool flush_bound = false;     // the only current stall cause is the
                                // memtable limit (flush cannot keep up): this
                                // is the paper's congestion symptom, so it does
                                // not count as compaction debt (see PomeRcTick)
  bool stalled = false;         // write controller delayed/stopped, or stall
                                // time accumulated in this window
  bool comp_active = false;     // a compaction ran in this window
  double miss_ps = 0;           // Get seek misses per second
  double since_start_s = 0;     // seconds since the controller started
};

struct PomeRcState {
  // Controller state.
  int k_cong = 0;
  int cong_streak = 0;
  int calm_streak = 0;
  double ub_wal = 0;            // bytes/s
  double ub_l0 = 0;             // bytes/s
  double r_l0 = 0;              // smoothed flush service rate, bytes/s
  int l0_age = 1000;            // ticks since the last flush sample
  // Last decision (for the LOG line).
  double r_wal = 0;
  double miss_ps = 0;
  bool l0_valid = false;
  bool demand = false;
  bool stalled = false;
  bool flush_bound = false;
  bool comp_active = false;
  bool congested = false;
  bool read_relief = false;
  // Snapshots kept by DBImpl::PomeRcTick (guarded by the DB mutex).
  uint64_t start_us = 0;
  uint64_t last_us = 0;
  uint64_t wal0 = 0;
  uint64_t usr0 = 0;
  uint64_t fb0 = 0;
  uint64_t fus0 = 0;
  uint64_t stall0 = 0;
  uint64_t comp_done_in_win = 0;
  uint64_t watchdog_kicks = 0;
  uint64_t ticks = 0;
};

// One controller step. Updates the upper bounds, decides congestion and moves
// s->k_cong by at most one step.
void PomeRcStep(const PomeRcConfig& c, const PomeRcInputs& in,
                PomeRcState* s);

}  // namespace ROCKSDB_NAMESPACE
