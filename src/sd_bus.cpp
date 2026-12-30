#include "sd_bus.h"

#include <atomic>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <sys/stat.h>
#include <esp_attr.h>
#include <esp_heap_caps.h>

// Shared SD_MMC policy. Preserve the original ECHO build flag as an alias.
#ifndef SD_SCAN_AHEAD
#if defined(ECHO_SD_SCAN_AHEAD)
#define SD_SCAN_AHEAD ECHO_SD_SCAN_AHEAD
#else
#define SD_SCAN_AHEAD 1
#endif
#endif
#include <esp_task_wdt.h>
#include <freertos/FreeRTOS.h>
#include <freertos/semphr.h>
#include <freertos/task.h>
#include <sdmmc_cmd.h>
#include <soc/soc_memory_types.h>

extern "C" esp_err_t __real_sdmmc_read_sectors(sdmmc_card_t *card, void *dst,
                                              size_t startSector, size_t sectorCount);
extern "C" esp_err_t __real_sdmmc_write_sectors(sdmmc_card_t *card, const void *src,
                                               size_t startSector, size_t sectorCount);

namespace
{
    // Reserve a DMA-capable sector buffer before the heap can fragment. Wrapping
    // the SDK sector calls covers FatFS metadata I/O as well as file payloads.
    DMA_ATTR uint8_t g_sdDmaSector[512];
    StaticSemaphore_t g_sdDmaMutexStorage;
    SemaphoreHandle_t g_sdDmaMutex = nullptr;

    // One synchronous probe at a time under the SD bus lock. Other
    // tasks cannot write to the probing task's counters.
    std::atomic<TaskHandle_t> probeTask{nullptr};
    sd_bus::PhaseStats *activePhase = nullptr;
    struct SectorProbe
    {
        sd_bus::PhaseStats *stats;
        uint32_t start;
        SectorProbe(sd_bus::PhaseStats *out, uint32_t before, bool locked)
            : stats(out), start(out ? micros() : 0)
        {
            if (!stats) return;
            stats->waitUs = start - before;
            stats->acquired = locked;
            if (locked)
            {
                activePhase = stats;
                probeTask.store(xTaskGetCurrentTaskHandle());
            }
        }
        ~SectorProbe()
        {
            if (stats && stats->acquired)
            {
                probeTask.store(nullptr);
                activePhase = nullptr;
                stats->elapsedUs = micros() - start;
            }
        }
    };

    // Count actual SDK submissions, including each individual sector
    // submitted through the reserved DMA buffer. No printing inside the bus.
    template<bool Write, typename Fn, typename Buffer>
    esp_err_t measureSector(Fn fn, sdmmc_card_t *card, Buffer buf,
                            size_t sector, size_t count, bool bounce)
    {
        const auto task = probeTask.load();
        if (!task || task != xTaskGetCurrentTaskHandle())
            return fn(card, buf, sector, count);
        auto &s = *activePhase;
        const uint32_t start = micros();
        const esp_err_t result = fn(card, buf, sector, count);
        const uint32_t elapsed = micros() - start;
        ++(Write ? s.writes : s.reads);
        (Write ? s.writeSectors : s.readSectors) += count;
        (Write ? s.writeUs : s.readUs) += elapsed;
        auto &peak = Write ? s.maxWriteUs : s.maxReadUs;
        if (elapsed > peak) peak = elapsed;
        if (bounce) ++s.bounceCalls;
        if (result != ESP_OK) ++s.errors;
        return result;
    }

#if SD_SCAN_AHEAD
    // Scoped to one synchronous metadata call under the recursive SD lock.
    // No cached bytes survive the call. The driver still sees all writes.
    class DirectoryScan;
    std::atomic<TaskHandle_t> scanOwner{nullptr};
    DirectoryScan *scan = nullptr;

    class DirectoryScan
    {
        static constexpr size_t block = 512;
        static constexpr size_t window = 8;
        uint8_t *data = nullptr;
        sdmmc_card_t *card = nullptr;
        size_t base = 0, valid = 0, next = 0;
        unsigned consecutive = 0;
        bool disabled = false;

    public:
        explicit DirectoryScan(const char *path)
        {
            // Limit the optimization to recording and archive paths.
            if (std::strncmp(path, "/pending/", 9) != 0 &&
                std::strncmp(path, "/inbox/", 7) != 0) return;
            // Nested metadata calls share the outer window.
            if (scanOwner.load()) return;
            scan = this;
            scanOwner.store(xTaskGetCurrentTaskHandle());
        }
        DirectoryScan(const DirectoryScan &) = delete;
        DirectoryScan &operator=(const DirectoryScan &) = delete;
        ~DirectoryScan()
        {
            if (scan != this) return;
            scanOwner.store(nullptr);
            scan = nullptr;
            if (data) heap_caps_free(data);
        }

        void invalidate()
        {
            valid = 0;
            consecutive = 0;
        }

        bool read(sdmmc_card_t *device, void *dst, size_t sector)
        {
            if (disabled || !device || !dst || device->csd.sector_size != block ||
                sector >= device->csd.capacity) return false;
            if (device != card)
            {
                invalidate();
                card = device;
            }
            const bool sequential = consecutive && sector == next;
            next = sector + 1;
            consecutive = sequential ? consecutive + 1 : 1;
            if (sector >= base && sector - base < valid)
            {
                std::memcpy(dst, data + (sector - base) * block, block);
                if (activePhase) ++activePhase->aheadHits;
                return true;
            }

            // Do not speculate for isolated FAT lookups. After two adjacent
            // reads, fetch up to eight sectors with a single driver call.
            if (consecutive < 3) return false;
            const size_t remaining = device->csd.capacity - sector;
            const size_t count = remaining < window ? remaining : window;
            if (count < 2) return false;
            if (!data)
            {
                constexpr uint32_t caps = MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT;
                if (heap_caps_get_free_size(caps) >= 32 * 1024 + window * block)
                    data = static_cast<uint8_t *>(heap_caps_malloc(window * block, caps));
                if (!data)
                {
                    disabled = true;
                    if (activePhase) ++activePhase->aheadSkips;
                    return false;
                }
            }
            valid = 0;
            if (activePhase) ++activePhase->aheadBatches;
            if (measureSector<false>(__real_sdmmc_read_sectors, device, data,
                                     sector, count, false) != ESP_OK)
            {
                // The failed sector may have been speculative. Retry only
                // the requested sector through the original path.
                disabled = true;
                if (activePhase) ++activePhase->aheadFallbacks;
                return false;
            }
            base = sector;
            valid = count;
            std::memcpy(dst, data, block);
            return true;
        }
    };

    DirectoryScan *currentScan()
    {
        const auto ownerTask = scanOwner.load();
        return ownerTask && ownerTask == xTaskGetCurrentTaskHandle() ? scan : nullptr;
    }
#endif

    bool useReservedSdSector(const sdmmc_card_t *card, const void *buffer, size_t sectorCount)
    {
        return g_sdDmaMutex != nullptr && card != nullptr && buffer != nullptr &&
               sectorCount != 0 && card->csd.sector_size > 0 &&
               static_cast<size_t>(card->csd.sector_size) <= sizeof(g_sdDmaSector) &&
               (!esp_ptr_dma_capable(buffer) || reinterpret_cast<uintptr_t>(buffer) % 4 != 0);
    }

    template<typename Byte, typename Transfer>
    esp_err_t transferWithReservedSdSector(sdmmc_card_t *card, Byte *buffer,
                                          size_t startSector, size_t sectorCount, Transfer transfer)
    {
        const size_t capacity = card->csd.capacity;
        if (startSector >= capacity || sectorCount > capacity - startSector)
        {
            return ESP_ERR_INVALID_SIZE;
        }
        if (xSemaphoreTake(g_sdDmaMutex, portMAX_DELAY) != pdTRUE)
        {
            return ESP_ERR_TIMEOUT;
        }

        const size_t sectorSize = card->csd.sector_size;
        esp_err_t result = ESP_OK;
        for (size_t i = 0; i < sectorCount; ++i)
        {
            result = transfer(card, buffer, startSector + i, sectorSize);
            if (result != ESP_OK)
            {
                break;
            }
            buffer += sectorSize;
        }
        xSemaphoreGive(g_sdDmaMutex);
        return result;
    }
}

extern "C" esp_err_t __wrap_sdmmc_read_sectors(sdmmc_card_t *card, void *dst,
                                              size_t startSector, size_t sectorCount)
{
#if SD_SCAN_AHEAD
    if (sectorCount == 1)
    {
        auto *window = currentScan();
        if (window && window->read(card, dst, startSector)) return ESP_OK;
    }
#endif
    if (!useReservedSdSector(card, dst, sectorCount))
    {
        return measureSector<false>(__real_sdmmc_read_sectors, card, dst, startSector, sectorCount, false);
    }
    return transferWithReservedSdSector(card, static_cast<uint8_t *>(dst), startSector, sectorCount,
        [](sdmmc_card_t *card, uint8_t *dst, size_t sector, size_t sectorSize) {
            const esp_err_t result = measureSector<false>(__real_sdmmc_read_sectors, card, g_sdDmaSector, sector, 1, true);
            if (result == ESP_OK)
            {
                std::memcpy(dst, g_sdDmaSector, sectorSize);
            }
            return result;
        });
}

extern "C" esp_err_t __wrap_sdmmc_write_sectors(sdmmc_card_t *card, const void *src,
                                               size_t startSector, size_t sectorCount)
{
#if SD_SCAN_AHEAD
    // Invalidate before any write attempt, including direct and failed I/O.
    if (auto *window = currentScan()) window->invalidate();
#endif
    if (!useReservedSdSector(card, src, sectorCount))
    {
        return measureSector<true>(__real_sdmmc_write_sectors, card, src, startSector, sectorCount, false);
    }
    return transferWithReservedSdSector(card, static_cast<const uint8_t *>(src), startSector, sectorCount,
        [](sdmmc_card_t *card, const uint8_t *src, size_t sector, size_t sectorSize) {
            std::memcpy(g_sdDmaSector, src, sectorSize);
            return measureSector<true>(__real_sdmmc_write_sectors, card, g_sdDmaSector, sector, 1, true);
        });
}

namespace sd_bus
{
    namespace
    {
        SemaphoreHandle_t g_sdBusMutex = nullptr;
        char g_sdMountPoint[64] = {}; // Access only while holding the SD bus.

        void ensureMutex()
        {
            if (g_sdBusMutex != nullptr)
            {
                return;
            }
            g_sdBusMutex = xSemaphoreCreateRecursiveMutex();
        }

        // This spinlock protects only small snapshots. Never wait on a
        // semaphore, log, allocate or do file I/O inside these sections.
        portMUX_TYPE traceMux = portMUX_INITIALIZER_UNLOCKED;
        Blocker owner, peak;
        uint32_t depth = 0;
        bool watching = false;
        uint32_t overlapStart = 0;

        void acquired(const char *operation, unsigned line)
        {
            const char *name = pcTaskGetName(nullptr);
            portENTER_CRITICAL(&traceMux);
            if (++depth == 1)
            {
                // Attribute nested operations to the outer critical section.
                strncpy(owner.task, name, sizeof(owner.task) - 1);
                owner.task[sizeof(owner.task) - 1] = 0;
                owner.operation = operation;
                owner.line = line;
                if (watching) overlapStart = millis();
            }
            portEXIT_CRITICAL(&traceMux);
        }

        // Called under traceMux. Unsigned subtraction handles clock wrap.
        void accountOwner(uint32_t now)
        {
            const uint32_t overlap = now - overlapStart;
            if (overlap > peak.overlapMs)
            {
                peak = owner;
                peak.overlapMs = overlap;
            }
        }

        void releaseBus()
        {
            portENTER_CRITICAL(&traceMux);
            if (depth && --depth == 0 && watching) accountOwner(millis());
            portEXIT_CRITICAL(&traceMux);
            xSemaphoreGiveRecursive(g_sdBusMutex);
        }

        // RecordTask is the timed caller. A second concurrent observer
        // can measure latency but must not consume the first one's owner.
        bool beginWatch()
        {
            portENTER_CRITICAL(&traceMux);
            const bool active = !watching;
            if (active)
            {
                peak = Blocker{};
                overlapStart = millis();
                watching = true;
            }
            portEXIT_CRITICAL(&traceMux);
            return active;
        }

        void endWatch(IoTiming &timing, bool active, bool locked, uint32_t waited)
        {
            timing.totalWaitMs += waited;
            const bool replace = waited > timing.maxWaitMs;
            if (active)
            {
                portENTER_CRITICAL(&traceMux);
                // On success the current owner is now the caller itself.
                if (!locked && depth) accountOwner(millis());
                if (replace) timing.blocker = peak;
                watching = false;
                portEXIT_CRITICAL(&traceMux);
            }
            else if (replace) timing.blocker = Blocker{};
            if (replace)
            {
                timing.maxWaitMs = waited;
                timing.timedOut = !locked;
            }
        }

        bool takeRecursive(uint32_t timeoutMs, const char *operation, unsigned line)
        {
            ensureMutex();
            if (g_sdBusMutex == nullptr)
            {
                return false;
            }

            const TickType_t sliceTicks = pdMS_TO_TICKS(SD_BUS_LOCK_WAIT_SLICE_MS > 0 ? SD_BUS_LOCK_WAIT_SLICE_MS : 1);
            uint32_t waitedMs = 0;
            while (true)
            {
                if (xSemaphoreTakeRecursive(g_sdBusMutex, sliceTicks) == pdTRUE)
                {
                    acquired(operation, line);
                    return true;
                }
                (void)esp_task_wdt_reset();
                if (timeoutMs == 0)
                {
                    return false;
                }
                waitedMs += SD_BUS_LOCK_WAIT_SLICE_MS;
                if (waitedMs >= timeoutMs)
                {
                    return false;
                }
            }
        }
    } // namespace

    void init()
    {
        if (g_sdDmaMutex == nullptr)
        {
            g_sdDmaMutex = xSemaphoreCreateMutexStatic(&g_sdDmaMutexStorage);
        }
        ensureMutex();
    }

    bool lock(uint32_t timeoutMs, const char *operation, unsigned line)
    {
        return takeRecursive(timeoutMs, operation, line);
    }

    void unlock()
    {
        if (g_sdBusMutex != nullptr)
        {
            releaseBus();
        }
    }

    Guard::Guard(uint32_t timeoutMs, const char *operation, unsigned line)
        : locked_(takeRecursive(timeoutMs, operation, line))
    {
    }

    Guard::~Guard()
    {
        if (locked_ && g_sdBusMutex != nullptr)
        {
            releaseBus();
        }
    }

    SdFile::SdFile(File file)
        : file_(file)
    {
    }

    SdFile::SdFile(const SdFile &other)
        : file_(other.file_)
    {
    }

    SdFile &SdFile::operator=(const SdFile &other)
    {
        if (this != &other)
        {
            file_ = other.file_;
        }
        return *this;
    }

    SdFile &SdFile::operator=(File file)
    {
        file_ = file;
        return *this;
    }

    SdFile::operator bool() const
    {
        return static_cast<bool>(file_);
    }

    int SdFile::available()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return 0;
        }
        return file_.available();
    }

    int SdFile::read()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return -1;
        }
        return file_.read();
    }

    int SdFile::peek()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return -1;
        }
        return file_.peek();
    }

    void SdFile::flush()
    {
        flush(nullptr);
    }

    void SdFile::flush(IoTiming *timing)
    {
        const uint32_t started = timing ? millis() : 0;
        const bool observing = timing && beginWatch();
        Guard g;
        const uint32_t ioStarted = timing ? millis() : 0;
        if (timing)
        {
            const uint32_t waited = ioStarted - started;
            endWatch(*timing, observing, g.locked(), waited);
        }
        if (!g.locked() || !file_)
        {
            return;
        }
        file_.flush();
        if (timing)
        {
            const uint32_t elapsed = millis() - ioStarted;
            timing->totalIoMs += elapsed;
            if (elapsed > timing->maxIoMs) timing->maxIoMs = elapsed;
        }
    }

    size_t SdFile::write(uint8_t c)
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return 0;
        }
        return file_.write(c);
    }

    size_t SdFile::write(const uint8_t *buf, size_t size)
    {
        return write(buf, size, nullptr);
    }

    size_t SdFile::write(const uint8_t *buf, size_t size, IoTiming *timing)
    {
        const uint32_t started = timing ? millis() : 0;
        const bool observing = timing && beginWatch();
        Guard g;
        const uint32_t ioStarted = timing ? millis() : 0;
        if (timing)
        {
            const uint32_t waited = ioStarted - started;
            endWatch(*timing, observing, g.locked(), waited);
        }
        if (!g.locked() || !file_)
        {
            return 0;
        }
        const size_t written = file_.write(buf, size);
        if (timing)
        {
            const uint32_t elapsed = millis() - ioStarted;
            timing->totalIoMs += elapsed;
            if (elapsed > timing->maxIoMs) timing->maxIoMs = elapsed;
        }
        return written;
    }

    size_t SdFile::read(uint8_t *buf, size_t size)
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return 0;
        }
        return file_.read(buf, size);
    }

    ReadResult SdFile::readAt(uint32_t offset, uint8_t *buf, size_t size,
                              uint32_t lockTimeoutMs, const char *reopenPath)
    {
        Guard guard(lockTimeoutMs);
        if (!guard.locked())
            return {ReadStatus::LockTimeout, 0, 0};
        if (reopenPath != nullptr)
        {
            // A fresh file handle clears any latched filesystem error.
            file_.close();
            errno = 0;
            file_ = SD_MMC.open(reopenPath, FILE_READ);
            if (!file_)
                return {ReadStatus::OpenFailed, 0, errno};
        }
        if (!file_)
            return {ReadStatus::InvalidFile, 0, 0};

        if (file_.position() != offset)
        {
            errno = 0;
            if (!file_.seek(offset))
                return {ReadStatus::SeekFailed, 0, errno};
        }

        errno = 0;
        const size_t bytes = file_.read(buf, size);
        if (bytes == 0)
            return {ReadStatus::NoData, 0, errno};
        return {ReadStatus::Ok, bytes, 0};
    }

    bool SdFile::seek(uint32_t pos)
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return false;
        }
        return file_.seek(pos);
    }

    void SdFile::close()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return;
        }
        file_.close();
    }

    size_t SdFile::size()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return 0;
        }
        return file_.size();
    }

    bool SdFile::isDirectory()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return false;
        }
        return file_.isDirectory();
    }

    const char *SdFile::name()
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return "";
        }
        return file_.name();
    }

    SdFile SdFile::openNextFile(const char *mode)
    {
        Guard g;
        if (!g.locked() || !file_)
        {
            return SdFile();
        }
        return SdFile(file_.openNextFile(mode));
    }

    String SdFile::getNextFileName(bool *isDir)
    {
        if (isDir)
        {
            *isDir = false;
        }
        Guard g;
        if (!g.locked() || !file_)
        {
            return String();
        }
        return file_.getNextFileName(isDir);
    }

    PathStatus pathStatus(const char *path, PhaseStats *stats, size_t *regularSize)
    {
        const uint32_t before = stats ? micros() : 0;
        Guard g;
        SectorProbe probe(stats, before, g.locked());
        if (!g.locked() || !path || path[0] != '/' || !g_sdMountPoint[0] ||
            SD_MMC.cardType() == CARD_NONE)
            return PathStatus::Error;

#if SD_SCAN_AHEAD
        DirectoryScan directoryScan(path);
#endif
        char fullPath[192];
        const int n = std::snprintf(fullPath, sizeof(fullPath), "%s%s", g_sdMountPoint, path);
        if (n <= 0 || size_t(n) >= sizeof(fullPath))
            return PathStatus::Error;
        struct stat info = {};
        errno = 0;
        if (::stat(fullPath, &info) == 0)
        {
            if (regularSize)
            {
                if (!S_ISREG(info.st_mode) || info.st_size < 0 ||
                    uint64_t(info.st_size) > SIZE_MAX)
                    return PathStatus::Error;
                *regularSize = size_t(info.st_size);
            }
            return PathStatus::Present;
        }
        return errno == ENOENT ? PathStatus::Missing : PathStatus::Error;
    }

    bool exists(const char *path)
    {
        Guard g;
        if (!g.locked() || path == nullptr)
        {
            return false;
        }
#if SD_SCAN_AHEAD
        DirectoryScan directoryScan(path);
#endif
        return SD_MMC.exists(path);
    }

    bool exists(const String &path)
    {
        return exists(path.c_str());
    }

    bool mkdir(const char *path)
    {
        Guard g;
        if (!g.locked() || path == nullptr)
        {
            return false;
        }
        return SD_MMC.mkdir(path);
    }

    bool mkdir(const String &path)
    {
        return mkdir(path.c_str());
    }

    bool rename(const char *pathFrom, const char *pathTo, PhaseStats *stats)
    {
        const uint32_t before = stats ? micros() : 0;
        Guard g;
        SectorProbe probe(stats, before, g.locked());
        if (!g.locked() || pathFrom == nullptr || pathTo == nullptr)
        {
            return false;
        }
#if SD_SCAN_AHEAD
        DirectoryScan directoryScan(pathFrom);
#endif
        return SD_MMC.rename(pathFrom, pathTo);
    }

    bool rename(const String &pathFrom, const String &pathTo)
    {
        return rename(pathFrom.c_str(), pathTo.c_str());
    }

    bool remove(const char *path)
    {
        Guard g;
        if (!g.locked() || path == nullptr)
        {
            return false;
        }
        return SD_MMC.remove(path);
    }

    bool remove(const String &path)
    {
        return remove(path.c_str());
    }

    bool rmdir(const char *path)
    {
        Guard g;
        if (!g.locked() || path == nullptr)
        {
            return false;
        }
        return SD_MMC.rmdir(path);
    }

    bool rmdir(const String &path)
    {
        return rmdir(path.c_str());
    }

    SdFile open(const char *path, const char *mode)
    {
        Guard g;
        if (!g.locked() || path == nullptr)
        {
            return SdFile();
        }
#if SD_SCAN_AHEAD
        DirectoryScan directoryScan(path);
#endif
        return SdFile(SD_MMC.open(path, mode));
    }

    SdFile open(const String &path, const char *mode)
    {
        return open(path.c_str(), mode);
    }

    uint8_t cardType()
    {
        Guard g;
        if (!g.locked())
        {
            return CARD_NONE;
        }
        return SD_MMC.cardType();
    }

    uint64_t totalBytes()
    {
        Guard g;
        if (!g.locked())
        {
            return 0;
        }
        return SD_MMC.totalBytes();
    }

    uint64_t usedBytes()
    {
        Guard g;
        if (!g.locked())
        {
            return 0;
        }
        return SD_MMC.usedBytes();
    }

    bool mount(const char *mountpoint, bool mode1bit, bool formatIfMountFailed, uint32_t frequency, uint8_t maxOpenFiles)
    {
        Guard g(SD_BUS_MOUNT_LOCK_TIMEOUT_MS);
        if (!g.locked())
        {
            return false;
        }
        if (!mountpoint || strlen(mountpoint) >= sizeof(g_sdMountPoint))
            return false;
        const bool mounted = SD_MMC.begin(mountpoint, mode1bit, formatIfMountFailed, frequency, maxOpenFiles);
        if (mounted)
            std::strcpy(g_sdMountPoint, mountpoint);
        else
            g_sdMountPoint[0] = '\0';
        return mounted;
    }

    void unmount()
    {
        Guard g(SD_BUS_MOUNT_LOCK_TIMEOUT_MS);
        if (!g.locked())
        {
            return;
        }
        SD_MMC.end();
        g_sdMountPoint[0] = '\0';
    }

}
