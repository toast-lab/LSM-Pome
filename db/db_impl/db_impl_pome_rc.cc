//  Pome I/O rate controller: congestion step (PomeRcStep) and the DB tick
//  (DBImpl::PomeRcTick). See db/db_impl/pome_rc.h for the design summary.

#include <algorithm>
#include <cinttypes>
#include <cmath>

#include "db/db_impl/db_impl.h"
#include "db/db_impl/pome_rc.h"
#include "logging/logging.h"

namespace ROCKSDB_NAMESPACE {
extern Urings urings;

void PomeRcStep(const PomeRcConfig& c, const PomeRcInputs& in,
                PomeRcState* s) {
  // L0 signal: flush service rate (bytes per second of flush). Smoothed; a
  // sample after a long gap replaces the average. Valid for 5 ticks.
  if (in.l0_sample) {
    s->r_l0 = (s->l0_age > 5) ? in.l0_sample_Bps
                              : 0.7 * s->r_l0 + 0.3 * in.l0_sample_Bps;
    s->l0_age = 0;
  } else if (s->l0_age < 1000) {
    s->l0_age++;
  }
  s->l0_valid = s->l0_age <= 5;
  s->r_wal = in.r_wal;
  s->miss_ps = in.miss_ps;
  s->stalled = in.stalled;
  s->flush_bound = in.flush_bound;
  s->comp_active = in.comp_active;

  // Upper bounds. Pinned: the paper's calibration with compaction disabled.
  // Learned: any rate seen in a window without a write stall is a lower bound
  // of the device's capability, so the UB is the decayed maximum of those.
  const double decay =
      std::pow(0.5, std::max(0.0, in.dt_s) / std::max(1e-9, c.ub_halflife_s));
  if (c.ub_wal_pinned) {
    s->ub_wal = c.ub_wal_Bps;
  } else if (!in.stalled && !in.flush_bound) {
    s->ub_wal = std::max(s->ub_wal * decay, in.r_wal);
  }
  if (c.ub_l0_pinned) {
    s->ub_l0 = c.ub_l0_Bps;
  } else if (!in.stalled && !in.flush_bound && s->l0_valid) {
    s->ub_l0 = std::max(s->ub_l0 * decay, s->r_l0);
  }

  // Congestion (paper): both WAL and L0 throughput drop to about half of
  // their upper bounds. Only counted while compaction runs (it is the cause
  // the controller can act on), while the client is actually writing, and
  // never during a write stall (a stall is relieved by more compaction, not
  // less).
  s->demand = s->ub_wal > 0 && in.r_wal >= c.demand * s->ub_wal;
  bool congested = s->ub_wal > 0 && s->ub_l0 > 0 && in.comp_active &&
                   !in.stalled && s->demand && s->l0_valid &&
                   in.r_wal < c.alpha * s->ub_wal &&
                   s->r_l0 < c.alpha * s->ub_l0;
  s->read_relief = c.miss_relax_ps > 0 && in.miss_ps >= c.miss_relax_ps;
  if (s->read_relief) {
    congested = false;
  }
  s->congested = congested;

  if (c.force_k >= 0 &&
      (c.force_until_s <= 0 || in.since_start_s < c.force_until_s)) {
    s->k_cong = std::min(c.K, c.force_k);
    s->cong_streak = 0;
    s->calm_streak = 0;
  } else if (congested) {
    // Halve the non-L0 scores once more (threshold x2), down to 2^-K.
    s->calm_streak = 0;
    if (++s->cong_streak >= c.hold) {
      s->k_cong = std::min(c.K, s->k_cong + 1);
      s->cong_streak = 0;
    }
  } else {
    // Congestion alleviated: restore by doubling. A stall or read pressure
    // restores immediately.
    s->cong_streak = 0;
    if (in.stalled || s->read_relief || ++s->calm_streak >= c.relax) {
      s->k_cong = std::max(0, s->k_cong - 1);
      s->calm_streak = 0;
    }
  }
  if (s->k_cong > c.K) s->k_cong = c.K;
  if (s->k_cong < 0) s->k_cong = 0;
}

void DBImpl::PomeRcTimerTick() {
  InstrumentedMutexLock l(&mutex_);
  if (shutting_down_.load(std::memory_order_acquire)) {
    return;
  }
  PomeRcTick();
}

void DBImpl::PomeRcTick() {
  mutex_.AssertHeld();
  const PomeRcConfig& c = urings.rc;
  if (c.mode != kPomeRcPaper || !opened_successfully_ ||
      default_cf_internal_stats_ == nullptr ||
      shutting_down_.load(std::memory_order_acquire)) {
    return;
  }
  PomeRcState& s = pome_rc_;
  const uint64_t now = immutable_db_options_.clock->NowMicros();
  InternalStats* st = default_cf_internal_stats_;
  const uint64_t wal = st->GetDBStats(InternalStats::kIntStatsWalFileBytes);
  const uint64_t usr = st->GetDBStats(InternalStats::kIntStatsBytesWritten);
  const uint64_t stl = st->GetDBStats(InternalStats::kIntStatsWriteStallMicros);
  const uint64_t fb = urings.rc_flush_bytes.load(std::memory_order_relaxed);
  const uint64_t fus = urings.rc_flush_us.load(std::memory_order_relaxed);
  if (s.last_us == 0) {
    s.start_us = s.last_us = now;
    s.wal0 = wal;
    s.usr0 = usr;
    s.stall0 = stl;
    s.fb0 = fb;
    s.fus0 = fus;
    s.comp_done_in_win = 0;
    urings.allowed_seeks.store(0, std::memory_order_relaxed);
    return;
  }
  // At most one step per tick (event ticks may come from any SuperVersion
  // install; 10% slack so the 1 s timer is not skipped by jitter).
  if (now < s.last_us + c.tick_us - c.tick_us / 10) {
    return;
  }
  const double dt = static_cast<double>(now - s.last_us) / 1e6;
  const uint32_t seeks =
      urings.allowed_seeks.exchange(0, std::memory_order_relaxed);

  PomeRcInputs in;
  in.dt_s = dt;
  // WAL bytes/s; with the WAL disabled fall back to user bytes/s.
  in.r_wal = static_cast<double>(wal > s.wal0 ? wal - s.wal0
                                              : (usr > s.usr0 ? usr - s.usr0
                                                              : 0)) /
             dt;
  if (fus > s.fus0 && fb >= s.fb0) {
    in.l0_sample = true;
    in.l0_sample_Bps = static_cast<double>(fb - s.fb0) /
                       (static_cast<double>(fus - s.fus0) / 1e6);
  }
  // Classify the write stall by its current cause. A stall caused by L0
  // file count or by pending compaction bytes is compaction debt: more
  // compaction relieves it, so it releases the throttle. A stall whose only
  // cause is the memtable limit means flushes cannot keep up; together with
  // low WAL and flush throughput that is exactly the paper's congestion
  // symptom, so it is not treated as debt (the per-version debt cap still
  // forces k to 0 once L0 or the pending bytes approach their limits).
  bool debt_stall = false;
  bool mem_stall = false;
  for (auto* cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped() || !cfd->initialized() || cfd->current() == nullptr) {
      continue;
    }
    const VersionStorageInfo* vs = cfd->current()->storage_info();
    const auto cc = ColumnFamilyData::GetWriteStallConditionAndCause(
        cfd->imm()->NumNotFlushed(), vs->l0_delay_trigger_count(),
        vs->estimated_compaction_needed_bytes(),
        *cfd->GetLatestMutableCFOptions(), *cfd->ioptions());
    if (cc.first != WriteStallCondition::kNormal) {
      if (cc.second == ColumnFamilyData::WriteStallCause::kMemtableLimit) {
        mem_stall = true;
      } else {
        debt_stall = true;
      }
    }
  }
  const bool wc_stall = write_controller_.IsStopped() ||
                        write_controller_.NeedsDelay() || stl > s.stall0;
  in.stalled = debt_stall || (wc_stall && !mem_stall);
  in.flush_bound = mem_stall && !debt_stall;
  in.comp_active = num_running_compactions_ > 0 || s.comp_done_in_win > 0;
  in.miss_ps = seeks / dt;
  in.since_start_s = static_cast<double>(now - s.start_us) / 1e6;

  const int old_k = s.k_cong;
  PomeRcStep(c, in, &s);
  s.ticks++;

  bool urgent = false;
  for (auto* cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped() || !cfd->initialized()) {
      continue;
    }
    cfd->compaction_picker()->set_pome_k_cong(s.k_cong);
    if (cfd->current() != nullptr &&
        cfd->current()->storage_info()->PomeKCap() == 0) {
      urgent = true;
    }
  }

  if (s.k_cong < old_k) {
    // Scores were "doubled back": levels may have become eligible.
    for (auto* cfd : *versions_->GetColumnFamilySet()) {
      if (cfd->IsDropped() || !cfd->initialized()) continue;
      SchedulePendingCompaction(cfd);
    }
    MaybeScheduleFlushOrCompaction();
  }

  // Watchdog: writes stalled and no compaction running or queued. Under this
  // controller the debt cap makes this impossible for pending-bytes stalls;
  // a kick that finds work is logged as evidence of a scheduling hole.
  if ((write_controller_.IsStopped() || write_controller_.NeedsDelay()) &&
      bg_compaction_scheduled_ == 0 && unscheduled_compactions_ == 0) {
    for (auto* cfd : *versions_->GetColumnFamilySet()) {
      if (cfd->IsDropped() || !cfd->initialized()) continue;
      SchedulePendingCompaction(cfd);
    }
    if (unscheduled_compactions_ > 0) {
      s.watchdog_kicks++;
      ROCKS_LOG_WARN(immutable_db_options_.info_log,
                     "[pome-rc] WATCHDOG kick n=%" PRIu64, s.watchdog_kicks);
    }
    MaybeScheduleFlushOrCompaction();
  }

  const double MB = 1048576.0;
  ROCKS_LOG_INFO(
      immutable_db_options_.info_log,
      "[pome-rc] t=%.1f k_cong=%d wal=%.1fMB/s ub_wal=%.1f l0svc=%.1fMB/s "
      "ub_l0=%.1f l0_valid=%d demand=%d comp=%d stalled=%d fb=%d cong=%d "
      "streak=%d/%d miss/s=%.0f running=%d wd=%" PRIu64,
      in.since_start_s, s.k_cong, s.r_wal / MB, s.ub_wal / MB, s.r_l0 / MB,
      s.ub_l0 / MB, (int)s.l0_valid, (int)s.demand, (int)s.comp_active,
      (int)s.stalled, (int)s.flush_bound, (int)s.congested, s.cong_streak, s.calm_streak,
      s.miss_ps, num_running_compactions_, s.watchdog_kicks);
  for (auto* cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped() || !cfd->initialized() || cfd->current() == nullptr) {
      continue;
    }
    const VersionStorageInfo* vs = cfd->current()->storage_info();
    const MutableCFOptions& m = *cfd->GetLatestMutableCFOptions();
    const uint64_t lim = m.soft_pending_compaction_bytes_limit
                             ? m.soft_pending_compaction_bytes_limit
                             : m.hard_pending_compaction_bytes_limit;
    const int kcap = vs->PomeKCap();
    const int keff = std::min(s.k_cong, kcap);
    const int base = vs->base_level();
    const double t_base =
        (cfd->ioptions()->compaction_style == kCompactionStyleLevel &&
         base > 0 && base < vs->num_levels())
            ? static_cast<double>(vs->MaxBytesForLevel(base))
            : 0.0;
    ROCKS_LOG_INFO(
        immutable_db_options_.info_log,
        "[pome-rc] cf=%s est=%" PRIu64 " lim=%" PRIu64
        " p=%.3f kcap=%d keff=%d l0=%d base=%d T_base=%.0f "
        "ratio[L1..L4]=%.2f,%.2f,%.2f,%.2f urgent=%d",
        cfd->GetName().c_str(), vs->estimated_compaction_needed_bytes(), lim,
        vs->PomeDebtP(), kcap, keff, vs->NumLevelFiles(0), base, t_base,
        vs->PomeRatio(1), vs->PomeRatio(2), vs->PomeRatio(3),
        vs->PomeRatio(4), (int)urgent);
  }

  s.last_us = now;
  s.wal0 = wal;
  s.usr0 = usr;
  s.stall0 = stl;
  s.fb0 = fb;
  s.fus0 = fus;
  s.comp_done_in_win = 0;
}

}  // namespace ROCKSDB_NAMESPACE
