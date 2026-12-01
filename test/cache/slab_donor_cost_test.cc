#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "cache/disk_lifetime_clock.h"
#include "cache/disk_lifetime_math.h"
#include "cache/disk_lifetime_state.h"
#include "cache/slab_allocator.h"
#include "common/kv_types.h"
#include "slab_allocator_test_peer.h"

namespace dfkv {
namespace {

constexpr uint64_t kExtentBytes = 1ULL << 30;
constexpr uint32_t kSmallSlot = 1U << 20;
constexpr uint32_t kLargeSlot = 2U << 20;
constexpr uint32_t kDonorExtents = 9;
constexpr uint32_t kDonorSlots = 1024;
constexpr uint64_t kSmallPayload = 4096;

BlockKey CostKey(uint64_t id) { return {id, 0, 73}; }

// This measures the complete allocator steal operation, including selection,
// in-memory release/rebinding and a successful no-op persistence callback.
// It excludes setup and all real disk/RDMA I/O. Identical occupied residents
// and callbacks, not identical GET counts, define the paired work budget.
class SlabDonorEqualWork : public testing::Test {
 protected:
  SlabDonorEqualWork()
      : clock_(DiskLifetimeHorizon(config_), [this] { return seconds_; }) {}

  void Prepare(bool lifetime, bool hot) {
    seconds_ = 0;
    persistence_calls_ = 0;
    fail_persistence_ = false;
    selected_extent_ = std::numeric_limits<uint32_t>::max();
    SlabAllocator::Options options;
    options.extent_bytes = kExtentBytes;
    options.num_extents = 12;
    options.align = kSmallSlot;
    options.on_extent_rebind = [this](uint32_t extent) {
      selected_extent_ = extent;
      ++persistence_calls_;
      return !fail_persistence_;
    };
    if (lifetime) {
      options.track_lifetime_state = true;
      options.lifetime_max_reads = static_cast<uint32_t>(config_.max_reads);
      options.lifetime_bucket_sec = config_.bucket_sec;
      options.lifetime_bucket_count =
          static_cast<uint32_t>(config_.bucket_count);
      options.lifetime_donor_config = &config_;
      options.lifetime_donor_clock = &clock_;
    }
    allocator_ = std::make_unique<SlabAllocator>(options);
    std::vector<SlabAllocator::RestoreEntry> entries;
    for (uint32_t extent = 0; extent < 12; ++extent) {
      const uint32_t size = extent < kDonorExtents ? kSmallSlot : kLargeSlot;
      for (uint32_t slot = 0; slot < kExtentBytes / size; ++slot) {
        const uint64_t id = static_cast<uint64_t>(extent) * kDonorSlots + slot;
        entries.push_back(
            {CostKey(id), size, extent, slot,
             extent < kDonorExtents ? kSmallPayload : kSmallSlot + 1ULL});
      }
    }
    ASSERT_TRUE(allocator_->RestoreBulk(entries));
    if (lifetime) {
      for (size_t index = 0; index < entries.size(); ++index) {
        const DiskLifetimeState state = NewDiskLifetimeState(0);
        SlabAllocatorTestPeer::CommitGeneration(allocator_.get(),
                                                entries[index].key, index + 1,
                                                &state, &config_, 0);
      }
    }
    // Synthetic elapsed time isolates the operation at the same age for both
    // policies; this is not evidence of native time progression or aging I/O.
    seconds_ = 185;
    // The hot extent is in the initial candidate prefix. KEEP is a binary
    // predicate, not a guarantee that a higher-score hot extent is spared.
    // Retention is observed below rather than assumed equal to legacy.
    if (hot) {
      for (uint32_t slot = 0; slot < kDonorSlots; ++slot) {
        const uint64_t id = slot;
        for (unsigned read = 0; read < 2; ++read) {
          SlabAllocator::SlotRef ref;
          ASSERT_TRUE(allocator_->Get(CostKey(id), &ref));
          if (lifetime) {
            EXPECT_EQ(SlabAllocatorTestPeer::ApplyLifetimeRead(
                          *allocator_, CostKey(id), id + 1, config_, clock_),
                      SlabAllocatorTestPeer::LifetimeReadResult::kApplied);
          }
        }
      }
    }
    donor_ = SlabAllocatorTestPeer::ClassIndex(*allocator_, kSmallSlot);
    target_ = SlabAllocatorTestPeer::ClassIndex(*allocator_, kLargeSlot);
    ASSERT_NE(donor_, target_);
    const std::vector<SlabAllocator::ClassStat> classes = allocator_->Classes();
    ASSERT_EQ(classes[donor_].extents, 9U);
    ASSERT_EQ(classes[target_].extents, 3U);
    ASSERT_EQ(classes[donor_].resident, 9U * kDonorSlots);
    ASSERT_EQ(allocator_->PoolExtents(), 0U);
  }

  void CheckRelease(const std::vector<BlockKey>& victims) {
    ASSERT_EQ(victims.size(), kDonorSlots);
    ASSERT_EQ(persistence_calls_, 1U);
    const std::vector<SlabAllocator::ClassStat> classes = allocator_->Classes();
    EXPECT_EQ(classes[donor_].extents, 8U);
    EXPECT_EQ(classes[target_].extents, 4U);
    EXPECT_EQ(classes[donor_].resident, 8U * kDonorSlots);
    EXPECT_EQ(classes[donor_].useful_bytes, 8ULL * kDonorSlots * kSmallPayload);
    ASSERT_LT(selected_extent_, kDonorExtents);
    std::vector<uint64_t> ids;
    for (const BlockKey& key : victims) {
      EXPECT_FALSE(allocator_->Contains(key));
      EXPECT_EQ(key.digest_lo, 0U);
      EXPECT_EQ(key.tenant_hash, 73U);
      ids.push_back(key.digest_hi);
    }
    std::sort(ids.begin(), ids.end());
    for (uint32_t slot = 0; slot < kDonorSlots; ++slot)
      EXPECT_EQ(ids[slot],
                static_cast<uint64_t>(selected_extent_) * kDonorSlots + slot);
    EXPECT_EQ(classes[target_].resident, 3U * 512);
    for (uint32_t extent = 9; extent < 12; ++extent)
      for (uint32_t slot = 0; slot < 512; ++slot)
        EXPECT_TRUE(allocator_->Contains(CostKey(extent * kDonorSlots + slot)));
  }

  DiskLifetimeConfig config_;
  uint64_t seconds_ = 0;
  DiskLifetimeClock clock_;
  std::unique_ptr<SlabAllocator> allocator_;
  size_t donor_ = 0;
  size_t target_ = 0;
  uint64_t persistence_calls_ = 0;
  bool fail_persistence_ = false;
  uint32_t selected_extent_ = 0;
};

TEST_F(SlabDonorEqualWork, CounterbalancedCostMatrix) {
  // Twelve fresh AB/BA pairs per population. Samples are observations, never
  // timing assertions or proof of disk persistence/production throughput.
  for (unsigned hot = 0; hot < 2; ++hot) {
    for (unsigned pair = 0; pair < 12; ++pair) {
      for (unsigned position = 0; position < 2; ++position) {
        const bool lifetime = (position ^ (pair & 1U)) != 0;
        ASSERT_NO_FATAL_FAILURE(Prepare(lifetime, hot != 0));
        std::vector<BlockKey> victims;
        const std::chrono::steady_clock::time_point start =
            std::chrono::steady_clock::now();
        const SlabAllocatorTestPeer::ExtentBindResult result =
            SlabAllocatorTestPeer::StealRestricted(*allocator_, donor_, target_,
                                                   &victims,
                                                   SlabAllocator::kStripeWays);
        const int64_t elapsed_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        ASSERT_EQ(result, SlabAllocatorTestPeer::ExtentBindResult::kBound);
        ASSERT_NO_FATAL_FAILURE(CheckRelease(victims));
        uint64_t hot_retained = 0;
        if (hot != 0) {
          for (uint32_t slot = 0; slot < kDonorSlots; ++slot)
            if (allocator_->Contains(CostKey(slot))) ++hot_retained;
        }
        uint64_t checksum = 0;
        for (const BlockKey& key : victims) checksum += key.digest_hi;
        if (lifetime) {
          const SlabAllocator::LifetimeDonorStats stats =
              allocator_->DonorStats();
          EXPECT_EQ(stats.released_residents, kDonorSlots);
          EXPECT_EQ(stats.freed_slot_bytes, kExtentBytes);
          EXPECT_EQ(stats.freed_payload_bytes, kDonorSlots * kSmallPayload);
        }
        const std::string name = "sample_" + std::to_string(hot) + "_" +
                                 std::to_string(pair) + "_" +
                                 std::to_string(position);
        RecordProperty(
            name,
            std::string(R"({"policy":")") + (lifetime ? "lifetime" : "legacy") +
                R"(","hot":)" + std::to_string(hot) +
                ",\"pair\":" + std::to_string(pair) +
                ",\"position\":" + std::to_string(position) +
                ",\"elapsed_ns\":" + std::to_string(elapsed_ns) +
                ",\"residents\":" + std::to_string(victims.size()) +
                ",\"slot_bytes\":" + std::to_string(kExtentBytes) +
                ",\"payload_bytes\":" +
                std::to_string(kDonorSlots * kSmallPayload) +
                ",\"persistence_callbacks\":" +
                std::to_string(persistence_calls_) +
                ",\"victim_id_sum\":" + std::to_string(checksum) +
                ",\"selected_extent\":" + std::to_string(selected_extent_) +
                ",\"hot_retained\":" + std::to_string(hot_retained) + "}");
      }
    }
  }
}

TEST_F(SlabDonorEqualWork, FloorStopsSecondMigration) {
  for (unsigned policy = 0; policy < 2; ++policy) {
    ASSERT_NO_FATAL_FAILURE(Prepare(policy != 0, false));
    std::vector<BlockKey> victims;
    ASSERT_EQ(SlabAllocatorTestPeer::StealRestricted(*allocator_, donor_,
                                                     target_, &victims, 8),
              SlabAllocatorTestPeer::ExtentBindResult::kBound);
    ASSERT_NO_FATAL_FAILURE(CheckRelease(victims));
    victims.clear();
    EXPECT_EQ(SlabAllocatorTestPeer::StealRestricted(*allocator_, donor_,
                                                     target_, &victims, 8),
              SlabAllocatorTestPeer::ExtentBindResult::kUnavailable);
    EXPECT_TRUE(victims.empty());
    EXPECT_EQ(persistence_calls_, 1U);
  }
}

TEST_F(SlabDonorEqualWork, AllDonorsPinnedForbidPersistence) {
  for (unsigned policy = 0; policy < 2; ++policy) {
    ASSERT_NO_FATAL_FAILURE(Prepare(policy != 0, false));
    for (uint32_t extent = 0; extent < kDonorExtents; ++extent)
      ASSERT_TRUE(allocator_->Pin(CostKey(extent * kDonorSlots)));
    std::vector<BlockKey> victims;
    EXPECT_EQ(SlabAllocatorTestPeer::StealRestricted(*allocator_, donor_,
                                                     target_, &victims, 8),
              SlabAllocatorTestPeer::ExtentBindResult::kUnavailable);
    EXPECT_TRUE(victims.empty());
    EXPECT_EQ(persistence_calls_, 0U);
    EXPECT_EQ(allocator_->Classes()[donor_].resident, 9U * kDonorSlots);
  }
}

TEST_F(SlabDonorEqualWork, FailedPersistenceKeepsEveryResident) {
  for (unsigned policy = 0; policy < 2; ++policy) {
    ASSERT_NO_FATAL_FAILURE(Prepare(policy != 0, false));
    fail_persistence_ = true;
    std::vector<BlockKey> victims;
    EXPECT_EQ(SlabAllocatorTestPeer::StealRestricted(*allocator_, donor_,
                                                     target_, &victims, 8),
              SlabAllocatorTestPeer::ExtentBindResult::kPersistenceError);
    EXPECT_TRUE(victims.empty());
    EXPECT_EQ(persistence_calls_, 1U);
    EXPECT_EQ(allocator_->Classes()[donor_].resident, 9U * kDonorSlots);
    EXPECT_EQ(allocator_->Classes()[donor_].extents, 9U);
    for (uint64_t id = 0; id < 9U * kDonorSlots; ++id)
      EXPECT_TRUE(allocator_->Contains(CostKey(id)));
  }
}

}  // namespace
}  // namespace dfkv
