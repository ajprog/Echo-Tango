#pragma once

#include <Arduino.h>
#include <FS.h>
#include <Stream.h>
#include <SD_MMC.h>
#include "config.h"

// Firmware-wide SD_MMC serialization. ESP32 SD_MMC is not task-safe; RecordTask,
// NetworkTask, logger, maintenance, MQTT, and CLI must not issue overlapping
// card operations. See docs/SD_BUS_LOCK.md.
//
// Lock order: domain mutexes (log, /pending, upload) first, SD bus last.
// Never take another mutex while holding the SD bus. Never hold the bus across
// Wi-Fi, long delays, or work that can log (logging may wait on this lock).

namespace sd_bus
{
    void init();

    bool lock(uint32_t timeoutMs = SD_BUS_LOCK_TIMEOUT_MS,
              const char *operation = __builtin_FUNCTION(), unsigned line = __builtin_LINE());
    void unlock();

    class Guard
    {
    public:
        explicit Guard(uint32_t timeoutMs = SD_BUS_LOCK_TIMEOUT_MS,
              const char *operation = __builtin_FUNCTION(), unsigned line = __builtin_LINE());
        ~Guard();
        Guard(const Guard &) = delete;
        Guard &operator=(const Guard &) = delete;
        bool locked() const { return locked_; }

    private:
        bool locked_ = false;
    };

    enum class ReadStatus
    {
        Ok,
        LockTimeout,
        InvalidFile,
        OpenFailed,
        SeekFailed,
        NoData
    };

    struct ReadResult
    {
        ReadStatus status;
        size_t bytes;
        int errorNumber;
    };

    // Optional per-caller measurements; never log while holding the SD bus.
    // Longest single owner overlap during the peak wait. No task pointer
    // survives the handoff. Operation is a compiler-provided static string.
    struct Blocker
    {
        char task[configMAX_TASK_NAME_LEN] = {};
        const char *operation = "unknown";
        unsigned line = 0;
        uint32_t overlapMs = 0;
    };

    struct IoTiming
    {
        Blocker blocker;
        bool timedOut = false;
        uint32_t totalWaitMs = 0;
        uint32_t totalIoMs = 0;
        uint32_t maxWaitMs = 0;
        uint32_t maxIoMs = 0;
    };

    class SdFile : public Stream
    {
    public:
        SdFile() = default;
        explicit SdFile(File file);
        SdFile(const SdFile &other);
        SdFile &operator=(const SdFile &other);
        SdFile &operator=(File file);

        explicit operator bool() const;

        int available() override;
        int read() override;
        int peek() override;
        void flush() override;
        void flush(IoTiming *timing);
        size_t write(uint8_t c) override;
        size_t write(const uint8_t *buf, size_t size) override;
        size_t write(const uint8_t *buf, size_t size, IoTiming *timing);

        size_t read(uint8_t *buf, size_t size);
        ReadResult readAt(uint32_t offset, uint8_t *buf, size_t size,
                          uint32_t lockTimeoutMs, const char *reopenPath);
        bool seek(uint32_t pos);
        void close();
        size_t size();
        bool isDirectory();
        const char *name();
        SdFile openNextFile(const char *mode = FILE_READ);
        // Enumerate SD directory metadata without opening the child file.
        String getNextFileName(bool *isDir);

    private:
        File file_;
    };

    // Unlike exists(), distinguishes a missing file from an I/O or lock failure.
    enum class PathStatus { Present, Missing, Error };
    struct PhaseStats
    {
        uint32_t waitUs = 0, elapsedUs = 0;
        uint32_t reads = 0, readSectors = 0, readUs = 0, maxReadUs = 0;
        uint32_t writes = 0, writeSectors = 0, writeUs = 0, maxWriteUs = 0;
        uint32_t bounceCalls = 0, errors = 0;
        uint32_t aheadBatches = 0, aheadHits = 0, aheadSkips = 0, aheadFallbacks = 0;
        bool acquired = false;
    };
    PathStatus pathStatus(const char *path, PhaseStats *stats = nullptr, size_t *regularSize = nullptr);

    bool exists(const char *path);
    bool exists(const String &path);
    bool mkdir(const char *path);
    bool mkdir(const String &path);
    bool rename(const char *pathFrom, const char *pathTo, PhaseStats *stats = nullptr);
    bool rename(const String &pathFrom, const String &pathTo);
    bool remove(const char *path);
    bool remove(const String &path);
    bool rmdir(const char *path);
    bool rmdir(const String &path);

    SdFile open(const char *path, const char *mode = FILE_READ);
    SdFile open(const String &path, const char *mode = FILE_READ);

    uint8_t cardType();
    uint64_t totalBytes();
    uint64_t usedBytes();

    bool mount(const char *mountpoint, bool mode1bit, bool formatIfMountFailed, uint32_t frequency, uint8_t maxOpenFiles);
    void unmount();
}