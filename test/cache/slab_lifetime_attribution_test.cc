#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <optional>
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

constexpr std::array<uint64_t, 3> kProtectionWindows = {180, 60, 15};
constexpr uint32_t kObservationTime = 300;

BlockKey Key(uint64_t id) { return {id, 0, 17}; }

DiskLifetimeConfig Config(uint64_t protect_sec) {
  DiskLifetimeConfig config;
  config.protect_sec = protect_sec;
  config.bucket_count = 64;
  config.bucket_sec = 400000;
  return config;
}

SlabAllocator::Options Options(const DiskLifetimeConfig& config) {
  SlabAllocator::Options options;
  options.extent_bytes = 2 * 4096;
  options.num_extents = 1;
  options.track_lifetime_state = true;
  options.lifetime_max_reads = 2;
  options.lifetime_bucket_count = 64;
  options.lifetime_bucket_sec = 400000;
  options.lifetime_read_window_sec = config.protect_sec;
  return options;
}

// Every parameter case uses the same per-object generation and time history.
// The test peer installs these valid states without payload I/O or extra GETs.
// The subsequent victim selection and persistence callback are production code.
void AddResidents(SlabAllocator& allocator, const DiskLifetimeConfig& config,
                  SlabAllocator::SlotRef* hot_ref,
                  SlabAllocator::SlotRef* unread_ref) {
  DiskLifetimeState hot = NewDiskLifetimeState(0);
  ASSERT_TRUE(ApplyDiskLifetimeRead(config, 180, &hot));
  ASSERT_TRUE(ApplyDiskLifetimeRead(config, 190, &hot));
  const DiskLifetimeState unread = NewDiskLifetimeState(200);
  std::vector<BlockKey> evicted;
  ASSERT_TRUE(allocator.Put(Key(1), 4096, hot_ref, &evicted));
  ASSERT_TRUE(evicted.empty());
  SlabAllocatorTestPeer::CommitGeneration(&allocator, Key(1), 1, &hot, &config,
                                          200);
  ASSERT_TRUE(allocator.Put(Key(2), 4096, unread_ref, &evicted));
  ASSERT_TRUE(evicted.empty());
  SlabAllocatorTestPeer::CommitGeneration(&allocator, Key(2), 2, &unread,
                                          &config, 200);
}

int64_t Score(const DiskLifetimeConfig& config,
              const DiskLifetimeState& state) {
  return DiskLifetimeScore(config, state.anchor, state.scoring_reads(),
                           state.first_early_read(), state.write_armed(),
                           kObservationTime);
}

TEST(SlabLifetimeAttribution, ProtectionWindowChangesActualClassVictim) {
  for (const uint64_t protect_sec : kProtectionWindows) {
    SCOPED_TRACE(protect_sec);
    const DiskLifetimeConfig config = Config(protect_sec);
    std::string error;
    ASSERT_TRUE(ValidateDiskLifetimeConfig(config, &error)) << error;
    uint64_t seconds = 0;
    const DiskLifetimeClock clock(DiskLifetimeHorizon(config),
                                  [&] { return seconds; });
    uint32_t persistence_calls = 0;
    uint32_t persisted_slot = UINT32_MAX;
    SlabAllocator::Options options = Options(config);
    options.on_slot_evict = [&](const SlabAllocator::SlotRef& ref) {
      ++persistence_calls;
      persisted_slot = ref.slot;
      return true;
    };
    SlabAllocator allocator(options);
    SlabAllocator::SlotRef hot_ref;
    SlabAllocator::SlotRef unread_ref;
    ASSERT_NO_FATAL_FAILURE(
        AddResidents(allocator, config, &hot_ref, &unread_ref));
    const std::optional<DiskLifetimeState> hot =
        SlabAllocatorTestPeer::LifetimeState(allocator, Key(1));
    const std::optional<DiskLifetimeState> unread =
        SlabAllocatorTestPeer::LifetimeState(allocator, Key(2));
    ASSERT_TRUE(hot.has_value());
    ASSERT_TRUE(unread.has_value());
    ASSERT_EQ(hot->scoring_reads(), 2);
    ASSERT_FALSE(hot->first_early_read());
    ASSERT_FALSE(hot->write_armed());
    ASSERT_TRUE(unread->write_armed());
    const int64_t hot_score = Score(config, *hot);
    const int64_t unread_score = Score(config, *unread);
    EXPECT_EQ(hot_score, 1209490);
    if (protect_sec == 180) {
      EXPECT_EQ(unread_score, 1814375);
      ASSERT_LT(hot_score, unread_score);
    } else {
      EXPECT_EQ(unread_score, protect_sec == 60 ? 604745 : 604712);
      ASSERT_LT(unread_score, hot_score);
    }
    seconds = kObservationTime;
    SlabAllocatorTestPeer::LifetimeScan scan(config, clock);
    std::vector<BlockKey> evicted;
    bool denied = false;
    ASSERT_TRUE(SlabAllocatorTestPeer::ScanLifetimeClass(
        allocator, hot_ref.cls, scan, &evicted, &denied));
    const bool evicts_hot = protect_sec == 180;
    EXPECT_FALSE(denied);
    EXPECT_EQ(evicted, std::vector<BlockKey>{Key(evicts_hot ? 1 : 2)});
    EXPECT_EQ(persistence_calls, 1U);
    EXPECT_EQ(persisted_slot, evicts_hot ? hot_ref.slot : unread_ref.slot);
    EXPECT_EQ(scan.victims, 1U);
    EXPECT_DOUBLE_EQ(scan.score.nonnegative_total_sec,
                     evicts_hot ? hot_score : unread_score);
    EXPECT_FALSE(allocator.Contains(Key(evicts_hot ? 1 : 2)));
    EXPECT_TRUE(allocator.Contains(Key(evicts_hot ? 2 : 1)));
    EXPECT_TRUE(SlabAllocatorTestPeer::LifetimeIndexesValid(allocator));
  }
}

TEST(SlabLifetimeAttribution, PinnedLowerScoreIsNotTheVictim) {
  const DiskLifetimeConfig config = Config(60);
  uint64_t seconds = 0;
  const DiskLifetimeClock clock(DiskLifetimeHorizon(config),
                                [&] { return seconds; });
  SlabAllocator allocator(Options(config));
  SlabAllocator::SlotRef hot_ref;
  SlabAllocator::SlotRef unread_ref;
  ASSERT_NO_FATAL_FAILURE(
      AddResidents(allocator, config, &hot_ref, &unread_ref));
  ASSERT_TRUE(allocator.Pin(Key(2)));
  seconds = kObservationTime;
  SlabAllocatorTestPeer::LifetimeScan scan(config, clock);
  std::vector<BlockKey> evicted;
  bool denied = false;
  ASSERT_TRUE(SlabAllocatorTestPeer::ScanLifetimeClass(
      allocator, hot_ref.cls, scan, &evicted, &denied));
  EXPECT_FALSE(denied);
  EXPECT_EQ(evicted, std::vector<BlockKey>{Key(1)});
  EXPECT_TRUE(allocator.Contains(Key(2)));
  uint64_t pin_skips = 0;
  for (const SlabAllocator::LifetimeBandScanStat& band :
       allocator.LifetimeBandScanStats()) {
    pin_skips += band.pin_skips;
  }
  EXPECT_GE(pin_skips, 1U);
  EXPECT_EQ(scan.victims, 1U);
  EXPECT_TRUE(allocator.Unpin(Key(2)));
  EXPECT_TRUE(SlabAllocatorTestPeer::LifetimeIndexesValid(allocator));
}

TEST(SlabLifetimeAttribution, FailedPersistenceIsNotASuccessfulEviction) {
  const DiskLifetimeConfig config = Config(180);
  uint64_t seconds = 0;
  const DiskLifetimeClock clock(DiskLifetimeHorizon(config),
                                [&] { return seconds; });
  uint32_t persistence_calls = 0;
  SlabAllocator::Options options = Options(config);
  options.on_slot_evict = [&](const SlabAllocator::SlotRef&) {
    ++persistence_calls;
    return false;
  };
  SlabAllocator allocator(options);
  SlabAllocator::SlotRef hot_ref;
  SlabAllocator::SlotRef unread_ref;
  ASSERT_NO_FATAL_FAILURE(
      AddResidents(allocator, config, &hot_ref, &unread_ref));
  seconds = kObservationTime;
  SlabAllocatorTestPeer::LifetimeScan scan(config, clock);
  std::vector<BlockKey> evicted;
  bool denied = false;
  EXPECT_FALSE(SlabAllocatorTestPeer::ScanLifetimeClass(
      allocator, hot_ref.cls, scan, &evicted, &denied));
  EXPECT_FALSE(denied);
  EXPECT_EQ(scan.result,
            SlabAllocatorTestPeer::LifetimeScanResult::kPersistenceError);
  EXPECT_EQ(persistence_calls, 1U);
  EXPECT_TRUE(evicted.empty());
  EXPECT_EQ(scan.victims, 0U);
  EXPECT_DOUBLE_EQ(scan.score.nonnegative_total_sec, 0);
  EXPECT_EQ(scan.freed_slot_bytes, 0U);
  EXPECT_EQ(scan.freed_payload_bytes, 0U);
  EXPECT_TRUE(allocator.Contains(Key(1)));
  EXPECT_TRUE(allocator.Contains(Key(2)));
  EXPECT_EQ(SlabAllocatorTestPeer::Generation(allocator, Key(1)), 1U);
  EXPECT_EQ(SlabAllocatorTestPeer::Generation(allocator, Key(2)), 2U);
  EXPECT_TRUE(SlabAllocatorTestPeer::LifetimeIndexesValid(allocator));
}

TEST(SlabLifetimeAttribution, ProtectionAlsoChangesFirstReadReward) {
  // Changing P is not an isolated BOOST experiment: a first read at 45 s
  // earns fw for P180/P60, but not P15, even with identical read history.
  for (const uint64_t protect_sec : kProtectionWindows) {
    SCOPED_TRACE(protect_sec);
    const DiskLifetimeConfig config = Config(protect_sec);
    DiskLifetimeState state = NewDiskLifetimeState(0);
    ASSERT_TRUE(ApplyDiskLifetimeRead(config, 45, &state));
    EXPECT_FALSE(state.write_armed());
    EXPECT_EQ(state.scoring_reads(), 1);
    EXPECT_EQ(state.first_early_read(), protect_sec > 45);
    EXPECT_EQ(DiskLifetimeBand(config, state.scoring_reads(),
                               state.first_early_read()),
              protect_sec > 45 ? 2 : 1);
  }
}

}  // namespace
}  // namespace dfkv
