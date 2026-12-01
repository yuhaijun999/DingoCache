#include <gtest/gtest.h>
#include <stdlib.h>  // NOLINT(hicpp-deprecated-headers,modernize-deprecated-headers)
#include <sys/stat.h>
#include <sys/types.h>

#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <future>
#include <mutex>
#include <string>

#include "cache/disk_slab_store.h"
#include "cache/slab_allocator.h"
#include "common/kv_types.h"
#include "common/status.h"

namespace dfkv {

// This executable has separate test peers; no production hook is installed.
class SlabAllocatorTestPeer {
 public:
  static bool MutexAvailable(SlabAllocator& allocator) {
    const std::unique_lock<std::mutex> lock(allocator.mu_, std::try_to_lock);
    return lock.owns_lock();
  }
};

class DiskSlabStoreTestPeer {
 public:
  static int TableFd(const DiskSlabStore& store) { return store.table_fd_; }
  static bool StoreMutexAvailable(DiskSlabStore& store) {
    const std::unique_lock<std::mutex> lock(store.mu_, std::try_to_lock);
    return lock.owns_lock();
  }
  static bool AllocatorMutexAvailable(DiskSlabStore& store) {
    return SlabAllocatorTestPeer::MutexAvailable(*store.alloc_);
  }
};

}  // namespace dfkv

namespace {

using dfkv::BlockKey;
using dfkv::DiskSlabStore;
using dfkv::DiskSlabStoreTestPeer;
using dfkv::Status;

enum class Call : unsigned char {
  kSync = 0,
  kWrite = 1,
};

// The gate pauses BEFORE the real syscall, not inside the kernel. It proves
// userspace lock ownership and propagation only, not writeback contention or
// the cause of a previously observed native RDMA completion timeout.
class SyscallGate {
 public:
  bool Arm(int fd, Call call) {
    struct stat identity {};
    if (::fstat(fd, &identity) != 0) return false;
    const std::lock_guard<std::mutex> lock(mu_);
    device_ = identity.st_dev;
    inode_ = identity.st_ino;
    call_ = call;
    armed_ = true;
    entered_ = false;
    released_ = false;
    expired_ = false;
    return true;
  }

  void Pause(int fd, Call call) {
    // Unmatched syscalls must retain errno just as though this probe were not
    // present. The actual syscall following Pause sets its own errno on error.
    const int saved_errno = errno;
    struct stat identity {};
    const bool valid = ::fstat(fd, &identity) == 0;
    std::unique_lock<std::mutex> lock(mu_);
    if (armed_ && valid && call == call_ && device_ == identity.st_dev &&
        inode_ == identity.st_ino) {
      armed_ = false;  // Only the first matching call is held.
      entered_ = true;
      cv_.notify_all();
      // Assertion failures must not leave a future/store destructor waiting
      // indefinitely. Expiration fails the test rather than passing silently.
      expired_ = !cv_.wait_for(lock, std::chrono::seconds(5),
                               [this] { return released_; });
    }
    errno = saved_errno;
  }

  bool WaitEntered() {
    std::unique_lock<std::mutex> lock(mu_);
    return cv_.wait_for(lock, std::chrono::seconds(2),
                        [this] { return entered_; });
  }

  void Release() {
    const std::lock_guard<std::mutex> lock(mu_);
    armed_ = false;
    released_ = true;
    cv_.notify_all();
  }

  bool Expired() {
    const std::lock_guard<std::mutex> lock(mu_);
    return expired_;
  }

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  dev_t device_ = 0;
  ino_t inode_ = 0;
  Call call_ = Call::kSync;
  bool armed_ = false;
  bool entered_ = false;
  bool released_ = false;
  bool expired_ = false;
};

SyscallGate& Gate() {
  static SyscallGate gate;
  return gate;
}

class DiskSyncWaitTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "dfkv-sync-wait-XXXXXX")
            .string();
    char* directory = ::mkdtemp(pattern.data());
    ASSERT_NE(directory, nullptr);
    directory_ = directory;
  }

  void TearDown() override {
    Gate().Release();
    EXPECT_FALSE(Gate().Expired());
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
  }

  DiskSlabStore::Options Options(uint32_t sync_ms = 0) const {
    DiskSlabStore::Options options;
    options.dir = directory_;
    options.extent_bytes = 1U << 20;
    options.capacity_bytes = 1U << 20;
    options.slot_granularity = 4096;
    options.table_sync_ms = sync_ms;
    options.reclaim_interval_ms = 0;
    return options;
  }

  static Status Put(DiskSlabStore& store, uint64_t id) {
    const std::string value(3000, 'v');
    return store.Cache(BlockKey{id, 0}, value.data(), value.size());
  }

  // Run on another thread so a regression cannot make the main test hang.
  static void ExpectOtherOperationsProgress(DiskSlabStore& store) {
    std::future<bool> operations = std::async(std::launch::async, [&store] {
      const DiskSlabStore::Stats stats = store.GetStats();
      std::string value;
      return !stats.failed &&
             store.Range(BlockKey{1, 0}, 0, 0, &value) == Status::kOk &&
             value == std::string(3000, 'v') && Put(store, 3) == Status::kOk;
    });
    const std::future_status state =
        operations.wait_for(std::chrono::seconds(1));
    EXPECT_EQ(state, std::future_status::ready);
    if (state != std::future_status::ready) Gate().Release();
    EXPECT_TRUE(operations.get());
  }

  // Source ownership plus the entered gate and pending waiter establish this
  // mechanism; a failed try_lock alone is not proof (it can fail spuriously).
  // While a selected inline sync is paused, its owner holds D then A. The
  // independently started GetStats call must wait for A; release then drains
  // every future before the store or gate can be destroyed.
  static void ExpectInlineLocks(DiskSlabStore& store) {
    EXPECT_FALSE(DiskSlabStoreTestPeer::StoreMutexAvailable(store));
    EXPECT_FALSE(DiskSlabStoreTestPeer::AllocatorMutexAvailable(store));
    std::promise<void> started;
    const std::future<void> ready = started.get_future();
    std::future<bool> stats =
        std::async(std::launch::async, [&store, &started] {
          started.set_value();
          return !store.GetStats().failed;
        });
    ready.wait();
    EXPECT_EQ(stats.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    Gate().Release();
    EXPECT_TRUE(stats.get());
  }

  std::string directory_;
};

TEST_F(DiskSyncWaitTest, BackgroundTableSyncLeavesSharedMutexesAvailable) {
  bool ok = false;
  DiskSlabStore store(Options(10), &ok);
  ASSERT_TRUE(ok);
  ASSERT_EQ(Put(store, 1), Status::kOk);
  ASSERT_TRUE(Gate().Arm(DiskSlabStoreTestPeer::TableFd(store), Call::kSync));
  // A second record ensures there is unsynced work even if the first cadence
  // completed before Arm. Existing class capacity avoids any inline bind.
  ASSERT_EQ(Put(store, 2), Status::kOk);
  EXPECT_TRUE(Gate().WaitEntered());
  EXPECT_TRUE(DiskSlabStoreTestPeer::StoreMutexAvailable(store));
  EXPECT_TRUE(DiskSlabStoreTestPeer::AllocatorMutexAvailable(store));
  ExpectOtherOperationsProgress(store);
  const DiskSlabStore::Stats during = store.GetStats();
  const DiskSlabStore::MetadataIoStats table =
      during.metadata_io[static_cast<size_t>(
          DiskSlabStore::MetadataIoPath::kTableSync)];
  EXPECT_GT(table.attempts, table.completed);
  Gate().Release();
}

TEST_F(DiskSyncWaitTest, InitialBindSyncHoldsStoreAndAllocatorMutexes) {
  bool ok = false;
  DiskSlabStore store(Options(), &ok);
  ASSERT_TRUE(ok);
  const uint64_t completed_before =
      store.GetStats()
          .metadata_io[static_cast<size_t>(
              DiskSlabStore::MetadataIoPath::kBindSync)]
          .completed;
  ASSERT_TRUE(Gate().Arm(DiskSlabStoreTestPeer::TableFd(store), Call::kSync));
  std::future<Status> put =
      std::async(std::launch::async, [&store] { return Put(store, 1); });
  EXPECT_TRUE(Gate().WaitEntered());
  EXPECT_EQ(put.wait_for(std::chrono::milliseconds(0)),
            std::future_status::timeout);
  ExpectInlineLocks(store);
  EXPECT_EQ(put.get(), Status::kOk);
  const DiskSlabStore::Stats after = store.GetStats();
  EXPECT_EQ(after
                .metadata_io[static_cast<size_t>(
                    DiskSlabStore::MetadataIoPath::kBindSync)]
                .completed,
            completed_before + 1);
}

TEST_F(DiskSyncWaitTest, ResidentDonorSyncHoldsStoreAndAllocatorMutexes) {
  bool ok = false;
  DiskSlabStore store(Options(), &ok);
  ASSERT_TRUE(ok);
  // Fill the only extent with 4 KiB class slots. A larger ordinary PUT must
  // obtain a resident donor, rather than a never-bound free extent.
  for (uint64_t id = 1; id <= 256; ++id) ASSERT_EQ(Put(store, id), Status::kOk);
  ASSERT_TRUE(Gate().Arm(DiskSlabStoreTestPeer::TableFd(store), Call::kSync));
  std::future<Status> put = std::async(std::launch::async, [&store] {
    const std::string value(6000, 'd');
    return store.Cache(BlockKey{257, 0}, value.data(), value.size());
  });
  EXPECT_TRUE(Gate().WaitEntered());
  EXPECT_EQ(put.wait_for(std::chrono::milliseconds(0)),
            std::future_status::timeout);
  ExpectInlineLocks(store);
  EXPECT_EQ(put.get(), Status::kOk);
  const DiskSlabStore::Stats after = store.GetStats();
  EXPECT_EQ(after
                .metadata_io[static_cast<size_t>(
                    DiskSlabStore::MetadataIoPath::kDonorSync)]
                .completed,
            1U);
}

TEST_F(DiskSyncWaitTest, OrdinaryRecordWriteLeavesSharedMutexesAvailable) {
  bool ok = false;
  DiskSlabStore store(Options(), &ok);
  ASSERT_TRUE(ok);
  ASSERT_EQ(Put(store, 1), Status::kOk);
  ASSERT_TRUE(Gate().Arm(DiskSlabStoreTestPeer::TableFd(store), Call::kWrite));
  std::future<Status> put =
      std::async(std::launch::async, [&store] { return Put(store, 2); });
  EXPECT_TRUE(Gate().WaitEntered());
  EXPECT_EQ(put.wait_for(std::chrono::milliseconds(0)),
            std::future_status::timeout);
  EXPECT_TRUE(DiskSlabStoreTestPeer::StoreMutexAvailable(store));
  EXPECT_TRUE(DiskSlabStoreTestPeer::AllocatorMutexAvailable(store));
  ExpectOtherOperationsProgress(store);
  EXPECT_EQ(put.wait_for(std::chrono::milliseconds(0)),
            std::future_status::timeout);
  Gate().Release();
  EXPECT_EQ(put.get(), Status::kOk);
}

}  // namespace

// GNU linker wrapping is enabled ONLY for this test executable. All calls,
// including the paused one, eventually reach the real syscall unchanged.
// The reserved spellings below are mandated by GNU --wrap, not project names.
// NOLINTNEXTLINE(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern "C" int __real_fdatasync(int fd);
// NOLINTNEXTLINE(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern "C" ssize_t __real_pwrite(int fd, const void* data, size_t length,
                                 off_t offset);
// NOLINTNEXTLINE(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern "C" int __wrap_fdatasync(int fd) {
  Gate().Pause(fd, Call::kSync);
  return __real_fdatasync(fd);
}
// NOLINTNEXTLINE(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern "C" ssize_t __wrap_pwrite(int fd, const void* data, size_t length,
                                 off_t offset) {
  Gate().Pause(fd, Call::kWrite);
  return __real_pwrite(fd, data, length, offset);
}
