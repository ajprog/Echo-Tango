#include "recorder.h"
#include "pcm_pipe.h"

#include <AudioKitHAL.h>
#include <ArduinoJson.h>
#include "sd_bus.h"
#include <audio_driver/es8388/es8388.h>
#include <esp_err.h>
#include <esp_task_wdt.h>
#include <esp_heap_caps.h>
#include <FS.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>
#include <atomic>
#include <cstring>
#include <ctime>
#include <algorithm>
#include "common.h"
#include "logger.h"
#include "main.h"
#include "network.h"
#include "timekeeper.h"
#include "upload_queue.h"

#if defined(ECHO)
#include "echo_hw.h"
#include "mqtt_task.h"
#include "networkHandller.h"
#endif

// Forward declaration for storage error tracking
extern void storage_recordWriteError();
extern void storage_recordReadError();

// Forward declaration for health metrics (defined in main.cpp)
extern SystemHealthMetrics g_healthMetrics;

// Session cache for /pending exists + day-folder mkdir (reset via recorder_invalidatePendingDirectoryCache)
static bool g_sessionPendingRootEnsured = false;
static String g_sessionEnsuredPendingDayDir;

namespace
{
    AudioKit kit;
    QueueHandle_t captureEvents = nullptr;
    const char *codecStage = "not_started";
    esp_err_t codecResult = ESP_OK;
    String currentRecordingPath;
    sd_bus::SdFile currentRecordingFile;
    std::atomic<bool> isRecording{false};
    enum class RecorderStop : uint8_t { Running, Drain, Finish, Parked };
    std::atomic<RecorderStop> stopMode{RecorderStop::Running};
    const char *stopLabel = "system_reboot";
    enum class SampleRequest : uint8_t { Idle, Pending, Starting, Started, Failed };
    std::atomic<SampleRequest> sampleRequest{SampleRequest::Idle};
    bool isSampleRecording = false;
    uint64_t recordingStartMs = 0;
    bool psramNameSuffix = false;
    unsigned long lastSoundMs = 0;
    time_t recordingStartEpoch = 0;
    size_t recordedBytes = 0;

    // SD recording: batch FAT flushes (finalize always flushes before close)
    constexpr unsigned long kSdRecordingFlushIntervalMs = 400;
    constexpr size_t kSdRecordingFlushByteThreshold = 32 * 1024;
    unsigned long sdRecordingLastFlushMs = 0;
    size_t sdRecordingBytesSinceFlush = 0;

    // RecordTask-owned per-clip diagnostics; no extra capture-loop logging.
    struct CaptureTiming
    {
        uint32_t timeoutElapsed = 0, timeoutLimit = 0;
        uint32_t triggerLag = 0;
        uint32_t setupMs = 0;
        bool split = false;
        uint32_t lastReadMs = 0;
        uint32_t maxGapMs = 0;
        uint32_t maxReadMs = 0;
        uint32_t emptyReads = 0;
        sd_bus::IoTiming write;
        sd_bus::IoTiming flush;
    };
    CaptureTiming captureTiming;

    // Live audio streaming callback
    LiveAudioCallback liveAudioCallback = nullptr;
    std::atomic<bool> liveAudioFeedEnabled{false};
    std::atomic<bool> recordingPausedForLiveSession{false};
    std::atomic<bool> mqttLineInRecordingEnabled{true};
    
    // PSRAM recording mode variables
    // Memory usage calculation:
    // - Per recording: 480000 bytes (audio) + 44 bytes (WAV header) = 480044 bytes
    // - Active recording buffer: 1 � 480044 bytes = 480044 bytes
    // - Queue slots (6): 6 � 480044 bytes = 2880264 bytes
    // - Total worst case: 7 � 480044 = 3360308 bytes � 3.36MB (leaves ~834KB headroom in 4MB PSRAM)
    uint8_t* psramRecordingBuffer = nullptr;
    size_t psramRecordingCapacity = 0;
    size_t psramRecordingOffset = 0;
    constexpr size_t kPsramRecordingMaxBytes = 480000; // 30 sec at 8kHz mono 16-bit

    // Session statistics tracking
    int sessionRecordingCount = 0;
    uint64_t sessionTotalDurationMs = 0;
    int sessionUploadedCount = 0;
    int sessionErrorCount = 0;
    // Publish a consistent snapshot without holding sessionLock during I/O.
    uint64_t activeStartMs = 0;
    size_t activeBytes = 0;
    bool activeClip = false;
    uint32_t sessionUtcDay = 0;
    portMUX_TYPE sessionLock = portMUX_INITIALIZER_UNLOCKED;
    
    // Last recording tracking
    portMUX_TYPE lastRecordingLock = portMUX_INITIALIZER_UNLOCKED;
    uint64_t lastRecordingStartMs = UINT64_MAX;
    time_t lastRecordingEpoch = 0;
    uint32_t lastRecordingDurationMs = 0;
    
    // Audio level tracking for VU meter
    float currentAudioLevel = 0.0f;
    float currentAudioDb = -120.0f;
    float minAudioLevel = 100.0f;
    float maxAudioLevel = 0.0f;
    float minAudioDb = 0.0f;
    float maxAudioDb = -120.0f;
    float audioLevelSum = 0.0f;
    int audioLevelSampleCount = 0;
    
    // Peak sample and dynamic range tracking
    int16_t currentPeakSample = 0;
    float currentDynamicRangeUtil = 0.0f;
    int16_t maxPeakSample = 0;
    float maxDynamicRangeUtil = 0.0f;

    // Called with sessionLock held. The first valid UTC date anchors the
    // current session, including recordings made before clock sync.
    void updateSessionDay(time_t now)
    {
        if (!isEpochValid(now)) return;
        const uint32_t day = static_cast<uint32_t>(now / 86400);
        if (day == sessionUtcDay) return;
        const bool firstSync = sessionUtcDay == 0;
        sessionUtcDay = day;
        if (firstSync) return;

        sessionRecordingCount = 0;
        sessionTotalDurationMs = 0;
        sessionUploadedCount = 0;
        sessionErrorCount = 0;
        minAudioLevel = 100.0f;
        maxAudioLevel = 0.0f;
        minAudioDb = 0.0f;
        maxAudioDb = -120.0f;
        audioLevelSum = 0.0f;
        audioLevelSampleCount = 0;
        maxPeakSample = 0;
        maxDynamicRangeUtil = 0.0f;
    }

    constexpr size_t kCodecGainLevelCount = 10;
    constexpr int8_t kCodecGainDbValues[kCodecGainLevelCount] = {-1, 0, 3, 6, 9, 12, 15, 18, 21, 24};
    constexpr es_mic_gain_t kCodecGainEnums[kCodecGainLevelCount] = {
        MIC_GAIN_MIN,
        MIC_GAIN_0DB,
        MIC_GAIN_3DB,
        MIC_GAIN_6DB,
        MIC_GAIN_9DB,
        MIC_GAIN_12DB,
        MIC_GAIN_15DB,
        MIC_GAIN_18DB,
        MIC_GAIN_21DB,
        MIC_GAIN_24DB};
    bool codecReady = false;

    // AudioCapture is the only I2S reader. RecordTask owns the clip, pre-roll,
    // filesystem, upload catalog and serial output. Never wait on a full ring.
    using Pipe = PcmPipe<kMonoBufferSamples>;
    Pipe pcm;
    uint32_t slots = 0;
    bool externalRing = false;
    TaskHandle_t captureTask = nullptr;
    std::atomic<bool> captureParked{false};
    std::atomic<uint32_t> epoch{0}, dropped{0}, dmaOver{0}, dmaError{0},
        emptyReads{0}, eventFull{0}, highWater{0}, received{0}, skipped{0}, readPeak{0};
    uint32_t lastEndMs = 0, expectedSample = 0, lastFault = 0, streamEpoch = 0;
    bool haveSample = false;
    // An odd generation gates playback. An in-flight read across a boundary
    // cannot be mistaken for live input. Only RecordTask changes this gate.
    struct OutputGate {
        OutputGate() { ++epoch; }
        ~OutputGate() { ++epoch; }
    };
    std::atomic<bool> accepting{false};
    uint32_t faults = 0, sequence = 0, priorRead = 0;
    bool afterGate = true;

    void pollI2s(bool report)
    {
        QueueHandle_t events = captureEvents;
        if (!events) return;
        if (report && uxQueueSpacesAvailable(events) == 0)
        {
            // Missing hardware notifications cannot prove continuity.
            ++eventFull;
            ++faults;
        }
        i2s_event_t event;
        while (xQueueReceive(events, &event, 0) == pdTRUE)
        {
            if (!report) continue;
            if (event.type == I2S_EVENT_RX_Q_OVF) { ++dmaOver; ++faults; }
            if (event.type == I2S_EVENT_DMA_ERROR) { ++dmaError; ++faults; }
        }
    }

    void captureOne()
    {
        const uint32_t generation = epoch.load();
        const bool enabled = accepting.load() && !(generation & 1);
        const bool muted = recordingPausedForLiveSession.load() || !mqttLineInRecordingEnabled.load();
        const uint32_t start = millis();
        const uint32_t gap = priorRead ? start - priorRead : 0;
        priorRead = start;
        const size_t bytes = kit.read(audioBuffer, sizeof(audioBuffer), pdMS_TO_TICKS(150));
        const uint32_t end = millis(), duration = end - start;
        const uint32_t beforeFaults = faults;
        pollI2s(enabled && !afterGate);
        if (!bytes) vTaskDelay(1); // Also yield on a failed codec while gated.
        if (!enabled || generation != epoch.load() || !accepting.load())
        {
            skipped += bytes / 4;
            afterGate = true;
            return;
        }
        afterGate = false;
        if (duration > readPeak.load()) readPeak.store(duration);
        if (!bytes) { ++emptyReads; return; }
        if ((bytes % 4) || bytes > sizeof(audioBuffer)) { ++faults; ++dmaError; return; }
        const uint32_t count = bytes / 4;
        const uint32_t first = sequence;
        sequence += count;
        received.store(sequence);
        // A block spanning a reported hardware failure is not trustworthy.
        if (faults != beforeFaults) { dropped += count; return; }
        Pipe::Block *b = pcm.reserve();
        if (!b) { dropped += count; return; }
        splitAudioBufferForRecording(audioBuffer, bytes, b->data, kMonoBufferSamples);
        b->stamp = {first, end, gap, duration, generation, faults, count, muted};
        pcm.publish();
        const uint32_t depth = pcm.depth();
        if (depth > highWater.load()) highWater.store(depth);
    }

    void acquirePcm(void *)
    {
        for (;;)
        {
            const RecorderStop mode = stopMode.load();
            if (mode == RecorderStop::Parked || mode == RecorderStop::Finish)
            {
                captureParked.store(true);
                for (;;) vTaskDelay(pdMS_TO_TICKS(500));
            }
            captureOne();
        }
    }

    void pipeReport(bool force = false)
    {
        static uint32_t last = 0, previousDrops = 0, previousOver = 0, previousErrors = 0;
        const uint32_t now = millis();
        const bool changed = previousDrops != dropped || previousOver != dmaOver || previousErrors != dmaError;
        if (!force && now-last < (changed ? 1000u : 15000u)) return;
        last = now;
        previousDrops = dropped; previousOver = dmaOver; previousErrors = dmaError;
        StaticJsonDocument<768> d;
        d["tm"] = getFormattedUtcTime(); d["ty"] = "event"; d["ev"] = "pcm_diag";
        d["mc"] = getDeviceId(); d["si"] = getSessionId();
        d["mode"] = !slots ? "unavailable" : captureTask ? "async" : "sync_fallback";
        d["schema"] = 1;
        d["codec_stage"] = codecStage;
        d["codec_result"] = int(codecResult);
        d["configured_max_ms"] = appSettings.audio.maxRecordingMs;
        d["capacity_ms"] = uint32_t(slots * kMonoBufferSamples / 8);
        d["dma_free"] = heap_caps_get_free_size(MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
        d["writer_stack_free"] = uxTaskGetStackHighWaterMark(nullptr);
        d["psram"] = externalRing; d["slots"] = slots; d["queued"] = pcm.depth();
        d["peak_slots"] = highWater.load(); d["samples"] = received.load();
        d["dropped_samples"] = previousDrops; d["gated_samples"] = skipped.load();
        d["dma_events"] = captureEvents != nullptr;
        d["dma_overruns"] = previousOver; d["dma_errors"] = previousErrors;
        d["event_full"] = eventFull.load(); d["empty"] = emptyReads.load();
        d["max_read_ms"] = readPeak.load();
        if (captureTask) d["stack_free"] = uxTaskGetStackHighWaterMark(captureTask);
        String line;
        serializeJson(d, line);
        serialWriteJsonAtomic(line);
    }

    void beginPipe()
    {
        if (slots || !codecReady) return;
        // At 8 kHz, 512 frames per block: 32.768 s down to 2.048 s.
        for (uint32_t n = 512; n >= 32; n >>= 1)
        {
            const size_t bytes = n * sizeof(Pipe::Block);
            if (heap_caps_get_free_size(MALLOC_CAP_SPIRAM) < bytes + 192 * 1024) continue;
            auto *p = static_cast<Pipe::Block *>(heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT));
            if (pcm.init(p, n)) { slots = n; externalRing = true; break; }
        }
        if (!slots)
        {
            auto *p = static_cast<Pipe::Block *>(heap_caps_malloc(4 * sizeof(Pipe::Block),
                                                                 MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT));
            if (pcm.init(p, 4)) slots = 4;
        }
        if (!slots)
        {
            // Retain the original input path even under heap pressure.
            static Pipe::Block emergency;
            if (pcm.init(&emergency, 1)) slots = 1;
        }
        if (slots > 1 && xTaskCreatePinnedToCore(acquirePcm, "AudioCapture", 4096, nullptr,
                                              4, &captureTask, 1) != pdPASS)
            captureTask = nullptr; // Single-reader synchronous fallback, explicitly reported.
    }

    uint8_t lastAppliedGainLevel = 255;

#if defined(ECHO)
    // Speaker / local playback / TX output — ECHO only (Edge/Tango have no speaker and do not transmit).
    bool lastAppliedSpeakerEnabled = false;
    uint8_t lastAppliedSpeakerVolume = 255;

    struct BeepRequest
    {
        int lengthMs = 0;
        int delayMs = 0;
        int count = 0;
        bool good = true;
    };

    QueueHandle_t g_beepQueue = nullptr;
    volatile bool g_isBeeping = false;

    enum class PlaybackCommand : uint8_t
    {
        Next = 0,
        Prev = 1,
    };

    struct PlaybackRequest
    {
        PlaybackCommand cmd = PlaybackCommand::Next;
    };

    QueueHandle_t g_playbackQueue = nullptr;
    volatile bool g_isPlayingFile = false;

    struct WavPlayRequest
    {
        char path[128];
        uint32_t playAtMs = 0; // millis() deadline; 0 means immediate
    };
    QueueHandle_t g_wavPlayQueue = nullptr;

#if defined(ECHO)
    struct CloudPlayRequest
    {
        char fileName[28];
        bool transmit = false;
    };
    QueueHandle_t g_cloudPlayQueue = nullptr;

    void ensureCloudPlayQueue()
    {
        if (g_cloudPlayQueue == nullptr)
        {
            g_cloudPlayQueue = xQueueCreate(1, sizeof(CloudPlayRequest));
        }
    }

    class CloudPlayResourceGuard
    {
    public:
        CloudPlayResourceGuard()
            : uploadWasPaused_(networkHandler_isUploadPaused()),
              recordingWasPaused_(recorder_isRecordingPausedForLiveSession())
        {
            networkHandler_setUploadPaused(true);
            recorder_setRecordingPausedForLiveSession(true);
            esp_task_wdt_reset();
        }

        ~CloudPlayResourceGuard()
        {
            // Brief pause before resuming uploads so WiFi/TCP can settle after download + playback.
            constexpr uint32_t kUploadResumeDelayMs = 2000;
            for (uint32_t elapsed = 0; elapsed < kUploadResumeDelayMs; elapsed += 100)
            {
                vTaskDelay(pdMS_TO_TICKS(100));
                esp_task_wdt_reset();
            }
            networkHandler_setUploadPaused(uploadWasPaused_);
            recorder_setRecordingPausedForLiveSession(recordingWasPaused_);
            esp_task_wdt_reset();
        }

    private:
        bool uploadWasPaused_;
        bool recordingWasPaused_;
    };

    struct RepeaterSimplexRequest
    {
        char path[128];
    };
    QueueHandle_t g_repeaterSimplexQueue = nullptr;
    bool g_pttAsserted = false;

    void ensureRepeaterSimplexQueue()
    {
        if (g_repeaterSimplexQueue == nullptr)
        {
            // Coalesce: only keep the latest request.
            g_repeaterSimplexQueue = xQueueCreate(1, sizeof(RepeaterSimplexRequest));
        }
    }

    void setPttOut(bool asserted)
    {
        if (g_pttAsserted == asserted)
        {
            return;
        }
        g_pttAsserted = asserted;
        digitalWrite(static_cast<uint8_t>(GPIO_PTT_OUT), asserted ? HIGH : LOW);
    }
#endif

    void ensureWavPlayQueue()
    {
        if (g_wavPlayQueue == nullptr)
        {
            // Coalesce: only keep the latest request.
            g_wavPlayQueue = xQueueCreate(1, sizeof(WavPlayRequest));
        }
    }

    struct MorseRequest
    {
        char text[128];
        uint16_t wpm = 18;
        uint16_t toneHz = 700;
        uint8_t volume = 60;
        uint8_t repeat = 1;
        bool cancel = false;
    };
    QueueHandle_t g_morseQueue = nullptr;
    volatile bool g_morseCancelFlag = false;

    void ensureMorseQueue()
    {
        if (g_morseQueue == nullptr)
        {
            // Coalesce: only keep the latest request.
            g_morseQueue = xQueueCreate(1, sizeof(MorseRequest));
        }
    }

    const char* morseForChar(char c)
    {
        // Letters
        switch (c)
        {
            case 'A': return ".-";
            case 'B': return "-...";
            case 'C': return "-.-.";
            case 'D': return "-..";
            case 'E': return ".";
            case 'F': return "..-.";
            case 'G': return "--.";
            case 'H': return "....";
            case 'I': return "..";
            case 'J': return ".---";
            case 'K': return "-.-";
            case 'L': return ".-..";
            case 'M': return "--";
            case 'N': return "-.";
            case 'O': return "---";
            case 'P': return ".--.";
            case 'Q': return "--.-";
            case 'R': return ".-.";
            case 'S': return "...";
            case 'T': return "-";
            case 'U': return "..-";
            case 'V': return "...-";
            case 'W': return ".--";
            case 'X': return "-..-";
            case 'Y': return "-.--";
            case 'Z': return "--..";
            // Numbers
            case '0': return "-----";
            case '1': return ".----";
            case '2': return "..---";
            case '3': return "...--";
            case '4': return "....-";
            case '5': return ".....";
            case '6': return "-....";
            case '7': return "--...";
            case '8': return "---..";
            case '9': return "----.";
            // Common punctuation
            case '.': return ".-.-.-";
            case ',': return "--..--";
            case '?': return "..--..";
            case '/': return "-..-.";
            case '=': return "-...-";
            case '+': return ".-.-.";
            case '-': return "-....-";
            case '(': return "-.--.";
            case ')': return "-.--.-";
            case ':': return "---...";
            case ';': return "-.-.-.";
            case '\'': return ".----.";
            case '"': return ".-..-.";
            case '!': return "-.-.--";
            case '@': return ".--.-.";
            default: return nullptr;
        }
    }

    void playSilenceMs(uint32_t ms)
    {
        if (!codecReady || ms == 0) return;
        constexpr int kSampleRate = 8000;
        const uint32_t totalSamples = (ms * kSampleRate) / 1000UL;
        static int16_t stereoZeros[256 * 2];
        memset(stereoZeros, 0, sizeof(stereoZeros));
        uint32_t written = 0;
        while (written < totalSamples && !g_morseCancelFlag)
        {
            const uint32_t chunk = std::min<uint32_t>(256, totalSamples - written);
            (void)kit.write(reinterpret_cast<const uint8_t*>(stereoZeros), chunk * 2 * sizeof(int16_t), pdMS_TO_TICKS(50));
            written += chunk;
            vTaskDelay(pdMS_TO_TICKS(1));
        }
    }

    void playToneMs(uint32_t ms, uint16_t toneHz)
    {
        if (!codecReady || ms == 0) return;
        constexpr int kSampleRate = 8000;
        const uint32_t totalSamples = (ms * kSampleRate) / 1000UL;
        float phase = 0.0f;
        const float phaseInc = 2.0f * PI * static_cast<float>(toneHz) / static_cast<float>(kSampleRate);
        constexpr int16_t kAmp = 12000;

        static int16_t stereo[256 * 2];
        uint32_t written = 0;
        while (written < totalSamples && !g_morseCancelFlag)
        {
            const uint32_t frames = std::min<uint32_t>(256, totalSamples - written);
            for (uint32_t i = 0; i < frames; ++i)
            {
                const int16_t s = static_cast<int16_t>(sinf(phase) * static_cast<float>(kAmp));
                phase += phaseInc;
                if (phase > 2.0f * PI) phase -= 2.0f * PI;
                stereo[i * 2] = s;
                stereo[i * 2 + 1] = s;
            }
            (void)kit.write(reinterpret_cast<const uint8_t*>(stereo), frames * 2 * sizeof(int16_t), pdMS_TO_TICKS(50));
            written += frames;
            vTaskDelay(pdMS_TO_TICKS(1));
        }
    }

    void playMorseBlocking(const MorseRequest& req)
    {
        OutputGate playbackGate;
        if (!codecReady)
        {
            return;
        }

        // Standard Morse timing: dot = 1200 / WPM (ms)
        const uint16_t wpm = std::max<uint16_t>(5, std::min<uint16_t>(60, req.wpm));
        const uint32_t dotMs = 1200UL / static_cast<uint32_t>(wpm);
        const uint32_t dashMs = dotMs * 3UL;
        const uint32_t intraElementGapMs = dotMs;      // between dots/dashes
        const uint32_t charGapMs = dotMs * 3UL;        // between letters
        const uint32_t wordGapMs = dotMs * 7UL;        // between words

        const uint16_t toneHz = std::max<uint16_t>(200, std::min<uint16_t>(2000, req.toneHz));

        // Force speaker on for playback, but honor provided volume (0-100).
        uint8_t vol = req.volume;
        if (vol > 100) vol = 100;
        kit.setMute(false);
        kit.setVolume(vol);

        auto isSpace = [](char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; };

        for (uint8_t r = 0; r < std::max<uint8_t>(1, req.repeat); ++r)
        {
            if (g_morseCancelFlag) break;

            bool firstChar = true;
            for (size_t i = 0; i < sizeof(req.text) && req.text[i] != '\0'; ++i)
            {
                if (g_morseCancelFlag) break;

                char c = req.text[i];
                if (isSpace(c))
                {
                    playSilenceMs(wordGapMs);
                    firstChar = true;
                    continue;
                }

                if (!firstChar)
                {
                    playSilenceMs(charGapMs);
                }
                firstChar = false;

                if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
                const char* code = morseForChar(c);
                if (code == nullptr)
                {
                    // Unknown: treat as word break.
                    playSilenceMs(wordGapMs);
                    firstChar = true;
                    continue;
                }

                for (size_t k = 0; code[k] != '\0'; ++k)
                {
                    if (g_morseCancelFlag) break;
                    const char sym = code[k];
                    if (sym == '.')
                    {
                        playToneMs(dotMs, toneHz);
                    }
                    else if (sym == '-')
                    {
                        playToneMs(dashMs, toneHz);
                    }
                    // Gap between elements (but not after last element; char gap handles that)
                    if (code[k + 1] != '\0')
                    {
                        playSilenceMs(intraElementGapMs);
                    }
                }
            }

            // Small pause between repeats.
            if (r + 1 < req.repeat)
            {
                playSilenceMs(wordGapMs);
            }
        }

        // Restore mute state per user setting.
        kit.setMute(!appSettings.speakerEnabled);
    }

    struct RecentRecording
    {
        char path[128];
        uint32_t durationMs = 0;
        time_t epoch = 0;
        bool played = false;
        bool valid = false;
    };

    RecentRecording* g_recent = nullptr;
    size_t g_recentCap = 0;
    size_t g_recentHead = 0; // next insert position
    int g_recentCursor = -1; // navigation cursor for next/prev

    void ensurePlaybackQueue()
    {
        if (g_playbackQueue == nullptr)
        {
            // Coalesce navigation: only keep the latest request.
            g_playbackQueue = xQueueCreate(1, sizeof(PlaybackRequest));
        }
    }

    void ensureRecentList()
    {
        if (g_recent != nullptr)
        {
            return;
        }
        g_recentCap = 64;
#if defined(ESP32)
        g_recent = static_cast<RecentRecording*>(heap_caps_malloc(sizeof(RecentRecording) * g_recentCap, MALLOC_CAP_SPIRAM));
#endif
        if (g_recent == nullptr)
        {
            g_recent = static_cast<RecentRecording*>(malloc(sizeof(RecentRecording) * g_recentCap));
        }
        if (g_recent != nullptr)
        {
            memset(g_recent, 0, sizeof(RecentRecording) * g_recentCap);
            g_recentHead = 0;
            g_recentCursor = -1;
        }
    }

    void recentAddRecording(const String& wavPath, uint32_t durationMs, time_t epoch)
    {
        ensureRecentList();
        if (g_recent == nullptr || g_recentCap == 0)
        {
            return;
        }

        RecentRecording& r = g_recent[g_recentHead];
        memset(&r, 0, sizeof(r));
        strncpy(r.path, wavPath.c_str(), sizeof(r.path) - 1);
        r.durationMs = durationMs;
        r.epoch = epoch;
        r.played = false;
        r.valid = true;

        g_recentCursor = static_cast<int>(g_recentHead); // move cursor to most recent
        g_recentHead = (g_recentHead + 1) % g_recentCap;
    }

    int findNextUnplayedFrom(int startIdx)
    {
        if (g_recent == nullptr || g_recentCap == 0)
        {
            return -1;
        }
        for (size_t step = 0; step < g_recentCap; ++step)
        {
            const int idx = (startIdx + static_cast<int>(step) + 1) % static_cast<int>(g_recentCap);
            const RecentRecording& r = g_recent[idx];
            if (r.valid && !r.played && r.path[0] != '\0')
            {
                return idx;
            }
        }
        return -1;
    }

    int findPrevAnyFrom(int startIdx)
    {
        if (g_recent == nullptr || g_recentCap == 0)
        {
            return -1;
        }
        for (size_t step = 0; step < g_recentCap; ++step)
        {
            int idx = startIdx - static_cast<int>(step) - 1;
            while (idx < 0) idx += static_cast<int>(g_recentCap);
            const RecentRecording& r = g_recent[idx];
            if (r.valid && r.path[0] != '\0')
            {
                return idx;
            }
        }
        return -1;
    }

    bool playWavFileBlocking(const char* path, int16_t volumeOverride = -1, bool speakerOutput = true)
    {
        OutputGate playbackGate;
        if (!codecReady || path == nullptr || path[0] == '\0')
        {
            return false;
        }
        if (!ensureStorage())
        {
            return false;
        }

        auto resolvePathIfMovedOrTypo = [&](const char* original, String& outResolved) -> bool
        {
            if (original == nullptr || original[0] == '\0')
            {
                return false;
            }

            // 1) As-is
            if (sd_bus::exists(original))
            {
                outResolved = String(original);
                return true;
            }

            // 2) Fix common extension typo: ".wwav" -> ".wav"
            String candidate = String(original);
            if (candidate.endsWith(".wwav"))
            {
                candidate = candidate.substring(0, candidate.length() - 5) + ".wav";
                if (sd_bus::exists(candidate))
                {
                    outResolved = candidate;
                    return true;
                }
            }

            // 3) If it was recorded in /pending but already moved to /inbox after upload, try predicted inbox path.
            if (candidate.startsWith("/pending/") && candidate.endsWith(".wav"))
            {
                String inboxPredicted;
                if (pendingWavToPredictedInboxPath(candidate, inboxPredicted) && inboxPredicted.length() > 0)
                {
                    if (sd_bus::exists(inboxPredicted))
                    {
                        outResolved = inboxPredicted;
                        return true;
                    }
                }
            }

            return false;
        };

        String resolvedPath;
        if (!resolvePathIfMovedOrTypo(path, resolvedPath))
        {
            logWarnf("[Playback] File not found: %s", path);
            return false;
        }

        sd_bus::SdFile f = sd_bus::open(resolvedPath.c_str(), FILE_READ);
        if (!f)
        {
            logWarnf("[Playback] Failed to open: %s", resolvedPath.c_str());
            return false;
        }

        // Skip WAV header (44 bytes for PCM16 mono in our recorder).
        if (f.size() <= 44)
        {
            f.close();
            return false;
        }
        (void)f.seek(44);
        esp_task_wdt_reset();

        // Playback volume: speaker path unmutes the codec; transmit path keeps line-out only (PA off).
        uint8_t vol = appSettings.speakerVolume;
        if (volumeOverride >= 0 && volumeOverride <= 100)
        {
            vol = static_cast<uint8_t>(volumeOverride);
        }
        if (vol > 100) vol = 100;
        if (speakerOutput)
        {
            kit.setMute(false);
            kit.setVolume(vol);
        }
        else
        {
            kit.setSpeakerActive(false);
            kit.setMute(false);
            kit.setVolume(vol);
        }

        static uint8_t ioBuf[1024];
        uint32_t wdtFeedCounter = 0;
        while (f.available())
        {
            const size_t n = f.read(ioBuf, sizeof(ioBuf));
            if (n == 0)
            {
                break;
            }

            // Convert mono int16 samples into stereo (L=R) in-place using a separate buffer.
            const size_t monoBytes = n - (n % 2);
            const size_t monoSamples = monoBytes / 2;
            static int16_t stereoBuf[1024]; // 1024 int16 = 512 stereo frames max
            const size_t frames = std::min(monoSamples, sizeof(stereoBuf) / (2 * sizeof(int16_t)));
            const int16_t* mono = reinterpret_cast<const int16_t*>(ioBuf);
            for (size_t i = 0; i < frames; ++i)
            {
                stereoBuf[i * 2] = mono[i];
                stereoBuf[i * 2 + 1] = mono[i];
            }

            (void)kit.write(reinterpret_cast<const uint8_t*>(stereoBuf), frames * 2 * sizeof(int16_t), pdMS_TO_TICKS(200));
            vTaskDelay(pdMS_TO_TICKS(1));

            if (++wdtFeedCounter >= 16)
            {
                esp_task_wdt_reset();
                wdtFeedCounter = 0;
            }
        }
        f.close();

        if (speakerOutput)
        {
            kit.setMute(!appSettings.speakerEnabled);
        }
        else
        {
            kit.setSpeakerActive(true);
            kit.setMute(!appSettings.speakerEnabled);
            if (appSettings.speakerEnabled)
            {
                kit.setVolume(appSettings.speakerVolume);
            }
        }
        return true;
    }

    void ensureBeepQueue()
    {
        if (g_beepQueue == nullptr)
        {
            g_beepQueue = xQueueCreate(8, sizeof(BeepRequest));
        }
    }

    void playBeepBlocking(const BeepRequest& req)
    {
        OutputGate playbackGate;
        if (!codecReady)
        {
            return;
        }

        // Legacy behavior: unmute for beeps, then restore mute per speakerEnabled.
        const bool restoreEnabled = appSettings.speakerEnabled;
        uint8_t restoreVol = appSettings.speakerVolume;
        if (restoreVol > 100) restoreVol = 100;

        kit.setMute(false);
        kit.setVolume(restoreVol);

        constexpr int kSampleRate = 8000;
        const float freq = req.good ? 1000.0f : 1500.0f;
        const int rampSamples = kSampleRate / 100; // 10ms
        const int fadeSamples = kSampleRate / 50;  // 20ms
        const int totalSamples = (req.lengthMs * kSampleRate) / 1000;
        if (totalSamples <= 0)
        {
            return;
        }

        float phase = 0.0f;
        const float phaseInc = 2.0f * PI * freq / static_cast<float>(kSampleRate);
        constexpr int16_t kAmp = 12000;

        auto writeOneStereoSample = [&](float gain)
        {
            const int16_t s = static_cast<int16_t>(sinf(phase) * static_cast<float>(kAmp) * gain);
            phase += phaseInc;
            if (phase > 2.0f * PI) phase -= 2.0f * PI;
            int16_t stereo[2] = {s, s};
            (void)kit.write(reinterpret_cast<const uint8_t*>(stereo), sizeof(stereo), pdMS_TO_TICKS(50));
        };

        for (int j = 0; j < req.count; ++j)
        {
            // Ramp up
            for (int i = 0; i < rampSamples; ++i)
            {
                writeOneStereoSample(static_cast<float>(i) / static_cast<float>(rampSamples));
            }

            // Sustain
            int written = rampSamples;
            const int sustainTarget = std::max(0, totalSamples - fadeSamples);
            while (written < sustainTarget)
            {
                writeOneStereoSample(1.0f);
                ++written;
            }

            // Fade out
            for (int i = fadeSamples - 1; i >= 0; --i)
            {
                writeOneStereoSample(static_cast<float>(i) / static_cast<float>(fadeSamples));
            }

            vTaskDelay(pdMS_TO_TICKS(std::max(0, req.delayMs)));
        }

        kit.setVolume(restoreVol);
        kit.setMute(!restoreEnabled);
    }
    // Startup inhibit window (avoid recording boot beeps/WAVs picked up by the mic).
    volatile uint32_t g_recordInhibitUntilMs = 0;
#endif // defined(ECHO)

    float dbSmoothingBuffer[kDbSmoothingWindow] = {0.0f};
    size_t dbSmoothingCount = 0;
    size_t dbSmoothingIndex = 0;
    float dbSmoothingSum = 0.0f;

    float currentRecordingMaxDb = -120.0f;
    uint32_t currentPreRecordMsApplied = 0;

    constexpr uint32_t kPreRecordBufferWindowMs = 5000;
    constexpr uint32_t kPreRecordMaxSampleRate = 8000;
    constexpr size_t kPreRecordBufferSamples = (kPreRecordMaxSampleRate * kPreRecordBufferWindowMs) / 1000;
    static_assert(kPreRecordBufferSamples > 0, "Pre-record buffer must reserve samples");

    // Pre-record buffers are large; keep them out of DRAM .bss to avoid link-time overflows.
    // Prefer PSRAM when available; fall back to heap if needed.
    int16_t* preRecordRing = nullptr;
    int16_t* preRecordScratch = nullptr;
    size_t preRecordRingWriteIndex = 0;
    size_t preRecordRingCount = 0;

    void appendAudioSamples(const int16_t *samples, size_t byteCount);
    void finalizeRecording(bool upload, const char *endReason, bool finishSdFile = true);

    bool ensurePreRecordBuffers()
    {
        if (preRecordRing != nullptr && preRecordScratch != nullptr)
        {
            return true;
        }

        // If one is allocated and the other isn't, clean up and retry.
        if (preRecordRing != nullptr || preRecordScratch != nullptr)
        {
            if (preRecordRing) { heap_caps_free(preRecordRing); preRecordRing = nullptr; }
            if (preRecordScratch) { heap_caps_free(preRecordScratch); preRecordScratch = nullptr; }
            preRecordRingWriteIndex = 0;
            preRecordRingCount = 0;
        }

        const size_t bytes = kPreRecordBufferSamples * sizeof(int16_t);

#if defined(ESP32)
        preRecordRing = static_cast<int16_t*>(heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM));
        preRecordScratch = static_cast<int16_t*>(heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM));
#endif
        if (preRecordRing == nullptr)
        {
            preRecordRing = static_cast<int16_t*>(malloc(bytes));
        }
        if (preRecordScratch == nullptr)
        {
            preRecordScratch = static_cast<int16_t*>(malloc(bytes));
        }

        if (preRecordRing == nullptr || preRecordScratch == nullptr)
        {
            if (preRecordRing) { free(preRecordRing); preRecordRing = nullptr; }
            if (preRecordScratch) { free(preRecordScratch); preRecordScratch = nullptr; }
            preRecordRingWriteIndex = 0;
            preRecordRingCount = 0;
            logErrorf("[Record] Failed to allocate pre-record buffers (bytes=%zu). Pre-record disabled.", bytes);
            return false;
        }

        memset(preRecordRing, 0, bytes);
        memset(preRecordScratch, 0, bytes);
        preRecordRingWriteIndex = 0;
        preRecordRingCount = 0;
        return true;
    }

    void pushPreRecordSamples(const int16_t *samples, size_t sampleCount)
    {
        if (samples == nullptr || sampleCount == 0)
        {
            return;
        }
        if (!ensurePreRecordBuffers())
        {
            return;
        }

        for (size_t i = 0; i < sampleCount; ++i)
        {
            preRecordRing[preRecordRingWriteIndex] = samples[i];
            preRecordRingWriteIndex = (preRecordRingWriteIndex + 1) % kPreRecordBufferSamples;
            if (preRecordRingCount < kPreRecordBufferSamples)
            {
                ++preRecordRingCount;
            }
        }
    }

    size_t copyRecentPreRecordSamples(int16_t *destination, size_t sampleCount)
    {
        if (destination == nullptr || sampleCount == 0 || preRecordRingCount == 0)
        {
            return 0;
        }
        if (!ensurePreRecordBuffers())
        {
            return 0;
        }

        const size_t available = std::min(preRecordRingCount, sampleCount);
        size_t startIndex = (preRecordRingWriteIndex + kPreRecordBufferSamples - available) % kPreRecordBufferSamples;
        const size_t firstCopy = std::min(available, kPreRecordBufferSamples - startIndex);
        
        std::memcpy(destination, preRecordRing + startIndex, firstCopy * sizeof(int16_t));
        if (available > firstCopy)
        {
            std::memcpy(destination + firstCopy, preRecordRing, (available - firstCopy) * sizeof(int16_t));
        }
        return available;
    }

    // Both destinations count pre-record and live PCM toward the clip limit.
    size_t recordingSampleLimit()
    {
        if (psramRecordingBuffer != nullptr)
        {
            return psramRecordingCapacity > sizeof(WaveHeader)
                       ? (psramRecordingCapacity - sizeof(WaveHeader)) / sizeof(int16_t)
                       : 0;
        }
        return static_cast<size_t>(uint64_t(appSettings.audio.sampleRate) *
                                   appSettings.audio.maxRecordingMs / 1000ULL);
    }

    uint32_t appendPreRecordAudio(size_t historyLimit)
    {
        if (psramRecordingBuffer == nullptr && !currentRecordingFile)
        {
            return 0;
        }
        if (!ensurePreRecordBuffers())
        {
            return 0;
        }

        const uint32_t configuredMs = appSettings.audio.preRecordMs;
        const uint32_t sampleRate = appSettings.audio.sampleRate;
        if (configuredMs == 0 || sampleRate == 0 || preRecordRingCount == 0)
        {
            return 0;
        }

        size_t requestedSamples = static_cast<size_t>((static_cast<uint64_t>(sampleRate) * configuredMs) / 1000ULL);
        if (requestedSamples == 0)
        {
            return 0;
        }

        // Leave room for new audio even if pre-record exceeds the clip limit.
        const size_t limit = recordingSampleLimit();
        if (limit <= kMonoBufferSamples)
        {
            return 0;
        }
        requestedSamples = std::min(requestedSamples, limit - kMonoBufferSamples);
        requestedSamples = std::min(requestedSamples, historyLimit);
        const size_t samplesToCopy = std::min(preRecordRingCount, requestedSamples);
        if (samplesToCopy == 0)
        {
            return 0;
        }

        const size_t copiedSamples = copyRecentPreRecordSamples(preRecordScratch, samplesToCopy);
        if (copiedSamples == 0)
        {
            return 0;
        }

        const float preRollDb = calculateDb(preRecordScratch, copiedSamples);
        if (preRollDb > currentRecordingMaxDb)
        {
            currentRecordingMaxDb = preRollDb;
        }

        appendAudioSamples(preRecordScratch, copiedSamples * sizeof(int16_t));

        const uint32_t renderedMs = static_cast<uint32_t>((static_cast<uint64_t>(copiedSamples) * 1000ULL) / sampleRate);
        return renderedMs;
    }

    float pushDbAndGetAverage(float db)
    {
        if (dbSmoothingCount < kDbSmoothingWindow)
        {
            dbSmoothingBuffer[dbSmoothingCount++] = db;
            dbSmoothingSum += db;
        }
        else
        {
            dbSmoothingSum -= dbSmoothingBuffer[dbSmoothingIndex];
            dbSmoothingBuffer[dbSmoothingIndex] = db;
            dbSmoothingSum += db;
            dbSmoothingIndex = (dbSmoothingIndex + 1) % kDbSmoothingWindow;
        }

        const size_t count = dbSmoothingCount < kDbSmoothingWindow ? dbSmoothingCount : kDbSmoothingWindow;
        return count > 0 ? dbSmoothingSum / static_cast<float>(count) : db;
    }

    void resetSoundDetection()
    {
        dbSmoothingCount = 0;
        dbSmoothingIndex = 0;
        dbSmoothingSum = 0.0f;
    }

    void clearPreRecordBuffers()
    {
        preRecordRingWriteIndex = 0;
        preRecordRingCount = 0;
    }

    void appendAudioSamples(const int16_t *samples, size_t byteCount)
    {
        // Keep writing to the active clip's buffer even if SD remounts.
        if (psramRecordingBuffer != nullptr)
        {
            const size_t bytesToCopy = std::min(byteCount, psramRecordingCapacity - psramRecordingOffset);
            memcpy(psramRecordingBuffer + psramRecordingOffset, samples, bytesToCopy);
            psramRecordingOffset += bytesToCopy;
            recordedBytes += bytesToCopy;
            return;
        }

        if (!isStorageModeSdCard())
        {
            finalizeRecording(false, "storage_mode_switch", false);
            return;
        }
        if (!currentRecordingFile)
        {
            finalizeRecording(false, "sd_invalid_handle", false);
            return;
        }

        size_t written = currentRecordingFile.write(reinterpret_cast<const uint8_t *>(samples), byteCount, &captureTiming.write);
        if (written == byteCount)
        {
            recordedBytes += written;
            sdRecordingBytesSinceFlush += written;
            const unsigned long now = millis();
            if (sdRecordingBytesSinceFlush >= kSdRecordingFlushByteThreshold ||
                (now - sdRecordingLastFlushMs) >= kSdRecordingFlushIntervalMs)
            {
                currentRecordingFile.flush(&captureTiming.flush);
                sdRecordingBytesSinceFlush = 0;
                sdRecordingLastFlushMs = now;
            }
            return;
        }

        // Leave the incomplete .tmp unpublished and switch future clips to PSRAM.
        recordedBytes += written;
        finalizeRecording(false, "sd_write_failure", false);
    }

    // The working file may open before time sync or before pre-record has
    // been written. Choose its final name only after both are accounted for.
    String createPendingRecordingPath(uint64_t triggerMs)
    {
        String path = pendingRecordingPath(recordingBasename(calculateEpochFromMillis(triggerMs), triggerMs));
        if (path.endsWith(".wav")) path.replace(".wav", ".tmp");
        return path;
    }

    void finalizeRecording(bool upload, const char *endReason, bool finishSdFile)
    {
        if (!isRecording)
        {
            return;
        }

        const uint32_t finalizeStarted = millis();
        const size_t stored = recordedBytes / sizeof(int16_t);
        const size_t target = recordingSampleLimit();
        const size_t targetShort = stored < target ? target - stored : 0;
        // Timestamp-derived estimate, not an assertion of lost samples.
        const int32_t clockDelta = int32_t(uint32_t(lastEndMs - uint32_t(recordingStartMs)) * 8u) - int32_t(stored);
        RecordingLookupTiming lookup;
        uint32_t headerMs = 0, closeMs = 0, lockMs = 0, renameMs = 0, catalogMs = 0;
        if (!isEpochValid(recordingStartEpoch))
        {
            recordingStartEpoch = calculateEpochFromMillis(recordingStartMs);
        }
        const bool inPsram = psramRecordingBuffer != nullptr;
        if (inPsram && isEpochValid(recordingStartEpoch))
        {
            psramNameSuffix = recordingStartEpoch == recorder_getLastRecordingEpoch();
        }
        String finishedRecordingPath = currentRecordingPath;
        uint32_t durationMs = 0;
        if (recordedBytes > 0 && appSettings.audio.sampleRate > 0)
        {
            durationMs = static_cast<uint32_t>((static_cast<uint64_t>(recordedBytes) * 1000ULL) /
                                               (appSettings.audio.sampleRate * sizeof(int16_t)));
        }

        const char *stopReason = (endReason != nullptr) ? endReason : "unknown";
        
        logDebugf("[Record] Finalizing recording (upload: %d, reason: %s, bytes: %zu, duration: %ums)", 
                  upload, stopReason, recordedBytes, durationMs);

        // Commit a WAV only after its final header was written successfully.
        bool sdClipFailed = false;
        if (!inPsram)
        {
            if (!finishSdFile || !currentRecordingFile)
            {
                sdClipFailed = true;
                if (finishSdFile)
                    stopReason = "sd_invalid_handle";
            }
            else
            {
                const WaveHeader header = makeWaveHeader(recordedBytes, appSettings.audio.sampleRate);
                sdClipFailed = !currentRecordingFile.seek(0) ||
                    currentRecordingFile.write(reinterpret_cast<const uint8_t *>(&header), sizeof(header)) != sizeof(header);
                if (sdClipFailed)
                    stopReason = "sd_write_failure";
                else
                    currentRecordingFile.flush();
            }
            const uint32_t closeStart = millis();
            headerMs = closeStart - finalizeStarted;
            currentRecordingFile.close();
            closeMs = millis() - closeStart;
        }
        if (sdClipFailed)
        {
            upload = false;
            if (isStorageModeSdCard())
            {
                storage_recordWriteError();
                // Publish the failure before releasing the recorder's SD ownership.
                storage_switchToPsramOnFailure();
            }
        }
        else if (inPsram)
        {
            if (recordedBytes > 0)
            {
                // Check if file should be discarded (too small)
                bool discard = upload && appSettings.audio.discardSmallFilesEnabled && 
                               durationMs < appSettings.audio.discardSmallFilesMinMs;
                
                if (discard)
                {
                    psramPool_return(psramRecordingBuffer);
                }
                else
                {
                    // Write WAV header at the beginning of buffer
                    const WaveHeader header = makeWaveHeader(recordedBytes, appSettings.audio.sampleRate);
                    memcpy(psramRecordingBuffer, &header, sizeof(header));
                    logDebugf("[Record] WAV header written to PSRAM buffer (size: %zu bytes)", 
                              sizeof(WaveHeader));
                    
                    // Add to PSRAM upload queue
                    size_t totalSize = sizeof(WaveHeader) + recordedBytes;
                    logDebugf("[Record] Adding to PSRAM queue (available_slots: %u, total_size: %zu)", 
                              psramQueue_getAvailableSlots(), totalSize);
                    if (!psramQueue_addRecording(psramRecordingBuffer, totalSize, durationMs, 
                                                  currentRecordingMaxDb, recordingStartEpoch, recordingStartMs, psramNameSuffix))
                    {
                        // Queue full - free the buffer
                        logErrorf("[Record] PSRAM audio dropped without uploading due to queue being full (discarding recording)");
                        psramPool_return(psramRecordingBuffer);
                    }
                    else
                    {
                        // Calculate queue size from available slots
                        size_t availableSlots = psramQueue_getAvailableSlots();
                        size_t queueSize = (availableSlots < kPsramQueueMaxEntries) ? 
                                          (kPsramQueueMaxEntries - availableSlots) : 0;
                        logDebugf("[Record] Recording queued successfully (queue_size: %u)", 
                                  static_cast<unsigned>(queueSize));
                    }
                }
            }
            else
            {
                psramPool_return(psramRecordingBuffer);
            }
            psramRecordingBuffer = nullptr;
            psramRecordingCapacity = 0;
            psramRecordingOffset = 0;

            finishedRecordingPath = recordingBasename(recordingStartEpoch, recordingStartMs, psramNameSuffix);
        }
        else
        {
            bool discardedSmallFile = false;
            bool renameToWavOk = !finishedRecordingPath.endsWith(".tmp");
            if (finishedRecordingPath.endsWith(".tmp"))
            {
                constexpr int kRenameLockAttempts = 3;
                constexpr uint32_t kRenameRetryDelayMs = 100;
                for (int attempt = 0; attempt < kRenameLockAttempts && !renameToWavOk; ++attempt)
                {
                    const uint32_t lockStart = millis();
                    const bool locked = uploadQueue_lockPendingDir(3000);
                    lockMs += uint32_t(millis() - lockStart);
                    if (locked)
                    {
                        const String wavPath = pendingRecordingTarget(recordingStartEpoch, recordingStartMs, &lookup);
                        const uint32_t renameStart = millis();
                        const bool renamed = !wavPath.isEmpty() && sd_bus::rename(finishedRecordingPath, wavPath);
                        renameMs += uint32_t(millis() - renameStart);
                        if (renamed)
                        {
                            finishedRecordingPath = wavPath;
                            renameToWavOk = true;
                            logDebugf("[Record] File renamed successfully: %s", wavPath.c_str());
                        }
                        else
                        {
                            logErrorf("[Record] Failed to rename %s to .wav\n", finishedRecordingPath.c_str());
                        }
                        uploadQueue_unlockPendingDir();
                    }
                    else
                    {
                        logErrorf("[Record] Failed to lock /pending directory for rename (attempt %d/%d)\n",
                                  attempt + 1, kRenameLockAttempts);
                    }
                    if (!renameToWavOk && attempt + 1 < kRenameLockAttempts)
                    {
                        delay(kRenameRetryDelayMs);
                    }
                }
            }
            if (upload && appSettings.audio.discardSmallFilesEnabled && durationMs < appSettings.audio.discardSmallFilesMinMs &&
                renameToWavOk)
            {
                if (uploadQueue_lockPendingDir(3000))
                {
                    discardedSmallFile = true;
                    logDebugf("[Record] Discarding small file: %s (duration: %ums < min: %ums)",
                              finishedRecordingPath.c_str(), durationMs,
                              appSettings.audio.discardSmallFilesMinMs);
                    if (sd_bus::remove(finishedRecordingPath))
                    {
                        logDebugf("[Record] Small file deleted successfully: %s",
                                  finishedRecordingPath.c_str());
                    }
                    else
                    {
                        logDebugf("[Record] Failed to delete small file: %s",
                                  finishedRecordingPath.c_str());
                    }
                    uploadQueue_unlockPendingDir();
                }
                else
                {
                    logErrorf("[Record] Failed to lock /pending directory for small-file discard\n");
                }
            }
            const uint32_t catalogStart = millis();
            // Clock recovery can append to the same daily catalog as RecordTask.
            const bool saved = !discardedSmallFile && renameToWavOk &&
                               finishedRecordingPath.startsWith("/pending/") && finishedRecordingPath.endsWith(".wav");
            if (saved && uploadQueue_lockPendingDir(3000))
            {
                String predictedInbox;
                if (pendingWavToPredictedInboxPath(finishedRecordingPath, predictedInbox))
                {
                    const uint64_t wavFileSizeBytes =
                        static_cast<uint64_t>(sizeof(WaveHeader)) + static_cast<uint64_t>(recordedBytes);
                    RecordingsSummaryLine rsl;
                    rsl.pendingPath = finishedRecordingPath;
                    rsl.inboxPath = predictedInbox;
                    rsl.durationMs = durationMs;
                    rsl.endReason = String(stopReason);
                    rsl.peakDb = currentRecordingMaxDb;
                    rsl.sizeBytes = wavFileSizeBytes;
                    rsl.sampleRate = appSettings.audio.sampleRate;
                    recordings_appendSummaryLine(rsl);
                }
#if defined(ECHO)
                recentAddRecording(finishedRecordingPath, durationMs, recordingStartEpoch);
#endif
                uploadQueue_unlockPendingDir();
            }
            else if (saved)
            {
                logWarnf("[Record] Catalog lock timed out for %s", finishedRecordingPath.c_str());
            }
            // Publish only after the catalog and playback history know the path.
            if (saved && (upload || !isEpochValid(recordingStartEpoch)))
            {
                // Persist basename on that day's SD upload_list (never enqueue .tmp)
                if (!uploadList_recordFinalized(finishedRecordingPath.c_str(), upload))
                {
                    logWarnf("[Record] Failed to add recording to day upload_list: %s", finishedRecordingPath.c_str());
                }
            }
            else if (upload && finishedRecordingPath.endsWith(".tmp"))
            {
                logWarnf("[Record] Leaving .tmp on SD (rename failed); not enqueued for upload: %s",
                         finishedRecordingPath.c_str());
            }
            catalogMs = millis() - catalogStart;
        }

#if defined(ECHO)
        // Repeater modes (ECHO-only)
        // - Simplex: after recording completes, transmit the recorded message.
        // - Duplex: TX is keyed during live audio; ensure we un-key once recording ends.
        if (appSettings.repeaterEnabled)
        {
            if (appSettings.repeaterMode == 2)
            {
                setPttOut(false);
            }
            else
            {
                if (upload && !inPsram && isStorageModeSdCard() && finishedRecordingPath.endsWith(".wav"))
                {
                    ensureRepeaterSimplexQueue();
                    if (g_repeaterSimplexQueue != nullptr)
                    {
                        RepeaterSimplexRequest rr;
                        memset(&rr, 0, sizeof(rr));
                        strncpy(rr.path, finishedRecordingPath.c_str(), sizeof(rr.path) - 1);
                        (void)xQueueOverwrite(g_repeaterSimplexQueue, &rr);
                    }
                }
            }
        }
#endif

        // Apply a midnight rollover before counting the first clip of the new day.
        const time_t completedAt = time(nullptr);
        portENTER_CRITICAL(&sessionLock);
        updateSessionDay(completedAt);
        activeClip = false;
        if (sdClipFailed)
        {
            sessionErrorCount++;
        }
        else
        {
            sessionRecordingCount++;
            sessionTotalDurationMs += durationMs;
        }
        portEXIT_CRITICAL(&sessionLock);
        if (!sdClipFailed)
        {
            g_healthMetrics.totalRecordedDurationSec += durationMs / 1000;
            portENTER_CRITICAL(&lastRecordingLock);
            lastRecordingStartMs = recordingStartMs;
            lastRecordingEpoch = recordingStartEpoch;
            portEXIT_CRITICAL(&lastRecordingLock);
            lastRecordingDurationMs = durationMs;
        }

        String summary = "[Record] ?? Stop recording : Audio level = ";
        summary += String(static_cast<double>(currentRecordingMaxDb), 2);
        summary += " dB, Duration = ";
        summary += String(static_cast<unsigned long>(durationMs));
        summary += " ms, End Reason = ";
        summary += stopReason;
        summary += ", Path = ";
        summary += finishedRecordingPath;
        logInfof("%s", summary.c_str());
        const uint32_t finishMs = millis() - finalizeStarted;

        // Send record_end event only on silence (not max_duration or other stops)
        if (stopReason != nullptr && strcmp(stopReason, "silence") == 0)
        {
            DynamicJsonDocument endDoc(512);
            endDoc["path"] = finishedRecordingPath;
            if (isEpochValid(recordingStartEpoch))
            {
                endDoc["timestamp"] = formatIsoTimestamp(recordingStartEpoch, recordingStartMs);
            }
            endDoc["durationMs"] = durationMs;
            endDoc["sample_rate"] = appSettings.audio.sampleRate;
            if (currentRecordingMaxDb > -120.0f)
            {
                endDoc["peakDb"] = currentRecordingMaxDb;
            }
            endDoc["endReason"] = String(stopReason);
            String endJson;
            serializeJson(endDoc, endJson);
            sendEvent("record_end", endJson);
        }
        
        // Print recording stop event to terminal in JSON format
        // Only RecordTask emits record_end. Keep this off its nested finalization stack.
        static StaticJsonDocument<1536> terminalDoc;
        terminalDoc.clear();
        terminalDoc["tm"] = getFormattedUtcTime();
        terminalDoc["ty"] = "event";
        terminalDoc["ms"] = "[Record] 🔴 Recording stopped";
        terminalDoc["ev"] = "record_end";
        terminalDoc["path"] = finishedRecordingPath;
        if (isEpochValid(recordingStartEpoch))
        {
            terminalDoc["ts"] = formatIsoTimestamp(recordingStartEpoch, recordingStartMs);
        }
        terminalDoc["dur"] = durationMs;
        terminalDoc["sr"] = appSettings.audio.sampleRate;
        if (currentRecordingMaxDb > -120.0f)
        {
            terminalDoc["db"] = currentRecordingMaxDb;
        }
        if (stopReason != nullptr)
        {
            terminalDoc["reason"] = String(stopReason);
        }
        JsonObject timing = terminalDoc.createNestedObject("capture");
        timing["storage"] = inPsram ? "PSRAM" : "SD";
        timing["limit_ms"] = uint32_t(target / 8); // 8 kHz mono samples
        timing["gap_ms"] = captureTiming.maxGapMs;
        timing["read_ms"] = captureTiming.maxReadMs;
        timing["empty_reads"] = emptyReads.load() - captureTiming.emptyReads;
        if (captureTiming.timeoutElapsed)
        {
            timing["timeout_elapsed_ms"] = captureTiming.timeoutElapsed;
            timing["timeout_limit_ms"] = captureTiming.timeoutLimit;
            timing["timeout_bytes"] = recordedBytes;
        }
        timing["pcm_depth"] = pcm.depth();
        timing["dma_overruns"] = dmaOver.load();
        timing["dropped_samples"] = dropped.load();
        timing["writer_lag_ms"] = uint32_t(finalizeStarted - lastEndMs);
        if (captureTiming.timeoutElapsed || !strcmp(stopReason, "max_duration") ||
            !strcmp(stopReason, "capture_gap"))
            timing["target_short_samples"] = uint32_t(targetShort);
        timing["clock_delta_samples"] = clockDelta;
        timing["sd_wait_ms"] = std::max(captureTiming.write.maxWaitMs, captureTiming.flush.maxWaitMs);
        timing["sd_write_ms"] = captureTiming.write.maxIoMs;
        timing["sd_flush_ms"] = captureTiming.flush.maxIoMs;
        // Extend the existing serial event once per clip, including timeouts.
        timing["split"] = captureTiming.split;
        timing["lag_ms"] = captureTiming.triggerLag;
        timing["setup_ms"] = captureTiming.setupMs;
        timing["pre_ms"] = currentPreRecordMsApplied;
        timing["finish_ms"] = finishMs;
        if (!inPsram)
        {
            timing["pending_exists_us"] = lookup.pendingUs;
            timing["inbox_exists_us"] = lookup.inboxUs;
            timing["pending_calls"] = lookup.pendingCalls;
            timing["inbox_calls"] = lookup.inboxCalls;
            timing["path_hits"] = lookup.hits;
            timing["pending_lock_ms"] = lockMs;
            timing["tmp_rename_ms"] = renameMs;
            timing["header_phase_ms"] = headerMs;
            timing["close_ms"] = closeMs;
            timing["catalog_ms"] = catalogMs;
            timing["sd_wait_total_ms"] = captureTiming.write.totalWaitMs + captureTiming.flush.totalWaitMs;
            timing["sd_write_total_ms"] = captureTiming.write.totalIoMs;
            timing["sd_flush_total_ms"] = captureTiming.flush.totalIoMs;
        }
        const bool flushPeak = captureTiming.flush.maxWaitMs > captureTiming.write.maxWaitMs;
        const auto &stall = flushPeak ? captureTiming.flush : captureTiming.write;
        timing["sd_wait_for"] = !stall.maxWaitMs ? "none" : (flushPeak ? "flush" : "write");
        timing["sd_lock_timeout"] = stall.timedOut;
        timing["sd_owner"] = stall.blocker.task[0] ? stall.blocker.task : "unknown";
        timing["sd_op"] = stall.blocker.operation;
        timing["sd_line"] = stall.blocker.line;
        timing["sd_overlap_ms"] = stall.blocker.overlapMs;
        terminalDoc["mc"] = getDeviceId();
        terminalDoc["si"] = getSessionId();
        String terminalJson;
        serializeJson(terminalDoc, terminalJson);
        serialWriteJsonAtomic(terminalJson);

        // Cleanup
        storage_endClip();
        isRecording = false;
        isSampleRecording = false;
        recordedBytes = 0;
        currentRecordingPath = String();
        currentRecordingMaxDb = -120.0f;
        recordingStartEpoch = 0;
        currentPreRecordMsApplied = 0;
        resetSoundDetection();
    }

    // Sample count remains the normal split boundary. Check wall time even
    // when the codec returns no samples or the capture loop skips a read.
    void checkRecordingProgress()
    {
        if (!isRecording) return;

        // Use the writer's input cursor while draining buffered audio. A slow
        // filesystem must not expire a clip whose remaining PCM is queued.
        // If there is no backlog the wall-clock guard still catches a dead codec.
        const uint32_t elapsed = Pipe::elapsed(uint32_t(recordingStartMs), lastEndMs,
                                              millis(), pcm.depth() && haveSample);
        const uint32_t limit = psramRecordingBuffer != nullptr
            ? std::min(appSettings.audio.maxRecordingMs, kPsramMaxRecordingMs)
            : appSettings.audio.maxRecordingMs;
        constexpr uint32_t graceMs = 1000; // Allow normal buffer and SD flush jitter.
        if (elapsed >= uint64_t(limit) + graceMs)
        {
            captureTiming.maxGapMs = std::max(captureTiming.maxGapMs,
                static_cast<uint32_t>(millis() - captureTiming.lastReadMs));
            captureTiming.timeoutElapsed = elapsed;
            captureTiming.timeoutLimit = limit;
            finalizeRecording(recordedBytes != 0, "capture_timeout");
            return;
        }

        portENTER_CRITICAL(&sessionLock);
        activeClip = true;
        activeStartMs = recordingStartMs;
        activeBytes = recordedBytes;
        portEXIT_CRITICAL(&sessionLock);
    }

    void startRecording(float detectedDb, unsigned long detectedAtMs, size_t previousClipSamples = 0)
    {
        if (system_rebootPending()) return;
        const uint64_t nowMs = recordingUptimeMs();
        const uint64_t triggerMs = nowMs - std::min<uint64_t>(nowMs, uint32_t(nowMs - detectedAtMs));
        String message = "[Record] 🔴 Start Audio recording : Audio level = ";
        message += String(static_cast<double>(detectedDb), 2);
        message += " dB, Max = ";
        message += String(static_cast<unsigned long>(appSettings.audio.maxRecordingMs));
        message += " ms";
        logEventf("%s", message.c_str());

        if (!ensureStorage())
        {
            logErrorf("[Record] Storage unavailable, cannot start recording");
            return;
        }

        // Claim SD ownership before selecting the recording backend.
        // If SD is unavailable or busy, keep this clip in PSRAM.
        captureTiming = CaptureTiming{};
        captureTiming.triggerLag = uint32_t(nowMs - triggerMs);
        captureTiming.split = previousClipSamples != 0;
        captureTiming.lastReadMs = lastEndMs;
        captureTiming.emptyReads = emptyReads.load();
        storage_beginClip();
        const bool usePsram = isRecordingModePsram();
        struct ReleaseFailedOpen
        {
            ~ReleaseFailedOpen() { if (!isRecording) storage_endClip(); }
        } releaseFailedOpen;

        // PSRAM mode - allocate buffer from PSRAM
        if (usePsram || isRecordingModePsram())
        {
            logDebugf("[Record] Starting PSRAM recording (max_bytes: %zu, queue_slots: %u)", 
                      (appSettings.audio.sampleRate * sizeof(int16_t) * std::min(appSettings.audio.maxRecordingMs, kPsramMaxRecordingMs)) / 1000,
                      psramQueue_getAvailableSlots());
            
            // Check if queue has available slots
            if (psramQueue_getAvailableSlots() == 0)
            {
                // Queue full - drop oldest entry to make room for new recording
                psramQueue_dropOldestEntry();
            }
            
            // Calculate max recording size based on max duration
            uint32_t maxRecordingMs = std::min(appSettings.audio.maxRecordingMs, kPsramMaxRecordingMs);
            size_t maxBytes = (appSettings.audio.sampleRate * sizeof(int16_t) * maxRecordingMs) / 1000;
            maxBytes = std::min(maxBytes, kPsramRecordingMaxBytes);

            psramRecordingBuffer = psramPool_take();
            if (psramRecordingBuffer == nullptr)
            {
                logErrorf("[Record] Failed to get PSRAM buffer from pool");
                logErrorf("[Record] PSRAM queue pending=%zu free_psram=%u", psramQueue_getPendingCount(), (unsigned)ESP.getFreePsram());
                return;
            }

            psramRecordingCapacity = maxBytes + sizeof(WaveHeader);
            psramRecordingOffset = sizeof(WaveHeader); // Leave space for header
        }
        else
        {
            // SD card mode - brief /pending lock for mkdir + open (retried if upload scan held mutex)
            bool pendingLocked = false;
            constexpr int kBeginLockAttempts = 3;
            constexpr uint32_t kBeginLockRetryDelayMs = 100;
            for (int attempt = 0; attempt < kBeginLockAttempts; ++attempt)
            {
                if (uploadQueue_lockPendingDir(3000))
                {
                    pendingLocked = true;
                    break;
                }
                if (attempt + 1 < kBeginLockAttempts)
                {
                    delay(kBeginLockRetryDelayMs);
                }
            }
            if (!pendingLocked)
            {
                logErrorf("[Record] Failed to lock /pending directory");
                return;
            }
            if (!g_sessionPendingRootEnsured)
            {
                if (!sd_bus::exists(kPendingDir))
                {
                    if (!sd_bus::mkdir(kPendingDir))
                    {
                        logErrorf("[Record] Failed to create /pending directory");
                        uploadQueue_unlockPendingDir();
                        storage_recordWriteError();
                        storage_switchToPsramOnFailure();
                        return;
                    }
                    logDebugf("[Record] Created /pending directory");
                }
                g_sessionPendingRootEnsured = true;
            }
            currentRecordingPath = createPendingRecordingPath(triggerMs);
            {
                const int ls = currentRecordingPath.lastIndexOf('/');
                if (ls > 0)
                {
                    const String parentDir = currentRecordingPath.substring(0, ls);
                    if (parentDir != g_sessionEnsuredPendingDayDir)
                    {
                        if (!storage_ensureDirectoryPath(parentDir.c_str()))
                        {
                            logErrorf("[Record] Failed to create pending day directory: %s", parentDir.c_str());
                            uploadQueue_unlockPendingDir();
                            storage_recordWriteError();
                            storage_switchToPsramOnFailure();
                            return;
                        }
                        g_sessionEnsuredPendingDayDir = parentDir;
                    }
                }
            }
            logDebugf("[Record] Starting SD card recording (path: %s)", 
                      currentRecordingPath.c_str());
            constexpr int kMaxStorageRetries = 3;
            bool fileOpened = false;
            for (int attempt = 0; attempt < kMaxStorageRetries && !fileOpened; ++attempt)
            {
                if (attempt > 0)
                {
                    delay(100 * attempt);
                    storage_recordWriteError();
                }
                currentRecordingFile = sd_bus::open(currentRecordingPath, FILE_WRITE);
                if (currentRecordingFile)
                {
                    logDebugf("[Record] File opened for recording (path: %s, attempt: %d)", 
                              currentRecordingPath.c_str(), attempt + 1);
                    fileOpened = true;
                    break;
                }
            }
            uploadQueue_unlockPendingDir();
            if (!fileOpened)
            {
                logErrorf("[Record] Failed to open file for recording");
                storage_recordWriteError();
                storage_switchToPsramOnFailure();
                return;
            }

            // Write placeholder header
            const WaveHeader header = makeWaveHeader(0, appSettings.audio.sampleRate);
            const size_t written = currentRecordingFile.write(reinterpret_cast<const uint8_t *>(&header), sizeof(header), &captureTiming.write);
            if (written != sizeof(header))
            {
                logErrorf("[Record] Failed to write WAV header");
                currentRecordingFile.close();
                storage_recordWriteError();
                storage_switchToPsramOnFailure();
                return;
            }
            currentRecordingFile.flush(&captureTiming.flush);
            sdRecordingLastFlushMs = millis();
            sdRecordingBytesSinceFlush = 0;
            logDebugf("[Record] WAV header written to file (size: %zu bytes)", sizeof(header));
        }

        isRecording = true;
        recordingStartMs = triggerMs;
        lastSoundMs = detectedAtMs;
        
        recordingStartEpoch = calculateEpochFromMillis(recordingStartMs);
        recordedBytes = 0;
        currentRecordingMaxDb = -120.0f;
        currentRecordingMaxDb = std::max(currentRecordingMaxDb, detectedDb);
        currentPreRecordMsApplied = 0;

        // A new trigger uses the full ring. A split can only repeat samples
        // that were actually present in the previous clip.
        const bool prependPreRecord = previousClipSamples == 0;
        {
            const size_t historyLimit = prependPreRecord ? kPreRecordBufferSamples : previousClipSamples;
            const uint32_t preAppliedMs = appendPreRecordAudio(historyLimit);
            if (!isRecording) // A failed SD write may have finalized the recording.
            {
                return;
            }
            if (preAppliedMs > 0)
            {
                currentPreRecordMsApplied = preAppliedMs;
                if (recordingStartMs >= preAppliedMs)
                {
                    recordingStartMs -= preAppliedMs;
                }
                else
                {
                    recordingStartMs = 0;
                }
                logDebugf("[Record] Pre-record audio applied (%ums)", preAppliedMs);
            }
        }

        if (!isRecording) return; // An SD pre-record write may have closed the file.
        captureTiming.setupMs = uint32_t(recordingUptimeMs() - nowMs);
        recordingStartEpoch = calculateEpochFromMillis(recordingStartMs);
        if (psramRecordingBuffer != nullptr)
        {
            psramNameSuffix = isEpochValid(recordingStartEpoch) && recordingStartEpoch == recorder_getLastRecordingEpoch();
            currentRecordingPath = recordingBasename(recordingStartEpoch, recordingStartMs, psramNameSuffix);
        }

        logDebugf("[Record] Recording started successfully (mode: %s, path: %s, pre_record: %ums)", 
                  psramRecordingBuffer != nullptr ? "PSRAM" : "SD",
                  currentRecordingPath.c_str(), 
                  currentPreRecordMsApplied);

        // Send record_begin event only on a new recording (not a split continuation)
        if (prependPreRecord)
        {
            DynamicJsonDocument recDoc(256);
            recDoc["path"] = currentRecordingPath;
            recDoc["timestamp"] = formatIsoTimestamp(recordingStartEpoch, recordingStartMs);
            recDoc["sample_rate"] = appSettings.audio.sampleRate;
            String recJson;
            serializeJson(recDoc, recJson);
            sendEvent("record_begin", recJson);
        }
        
        // Print recording start event to terminal in JSON format
        StaticJsonDocument<512> terminalDoc;
        terminalDoc["tm"] = getFormattedUtcTime();
        terminalDoc["ty"] = "event";
        terminalDoc["ms"] = "[Record] 🟢 Recording started";
        terminalDoc["ev"] = "record_begin";
        terminalDoc["path"] = currentRecordingPath;
        terminalDoc["ts"] = formatIsoTimestamp(recordingStartEpoch, recordingStartMs);
        terminalDoc["sr"] = appSettings.audio.sampleRate;
        terminalDoc["mc"] = getDeviceId();
        terminalDoc["si"] = getSessionId();
        String terminalJson;
        serializeJson(terminalDoc, terminalJson);
        serialWriteJsonAtomic(terminalJson);
    }

#if defined(ECHO)
    void serviceAudioOutput()
    {
        recorder_applySpeakerSettings();

        // Cloud recording playback (MQTT play_cloud / play_transmit): download + output, pause upload/record.
        if (g_cloudPlayQueue != nullptr)
        {
            CloudPlayRequest cpr;
            if (xQueueReceive(g_cloudPlayQueue, &cpr, 0) == pdTRUE)
            {
                if (cpr.fileName[0] != '\0')
                {
                    CloudPlayResourceGuard guard;
                    const bool wantTransmit = cpr.transmit;
                    const bool keyRadio = wantTransmit && appSettings.transmitEnabled;
                    const int16_t playVolume = wantTransmit
                        ? static_cast<int16_t>(appSettings.transmitVolume)
                        : -1;
                    const char *playLabel = wantTransmit ? "Cloud transmit" : "Cloud play";

                    logWarnf("[Playback] %s start: %s", playLabel, cpr.fileName);
                    esp_task_wdt_reset();

                    if (wantTransmit && !appSettings.transmitEnabled)
                    {
                        logWarnf("[Playback] TX disabled; playing without PTT: %s", cpr.fileName);
                        recorder_beep(250, 250, 2, false);
                        vTaskDelay(pdMS_TO_TICKS(500));
                        esp_task_wdt_reset();
                    }

                    const String path = resolvePlayFilePath(String(cpr.fileName), getDeviceId());
                    esp_task_wdt_reset();
                    if (path.length() > 0)
                    {
                        sd_bus::SdFile probe = sd_bus::open(path.c_str(), FILE_READ);
                        if (probe)
                        {
                            const size_t sz = probe.size();
                            probe.close();
                            if (sz > 44)
                            {
                                uint32_t durMs = static_cast<uint32_t>((sz - 44) / 32);
                                durMs = std::min(durMs + 3000u, 300000u);
                                recorder_inhibitRecordingForMs(durMs);
                            }
                        }
                        g_isPlayingFile = true;
                        if (keyRadio)
                        {
                            setPttOut(true);
                        }
                        (void)playWavFileBlocking(path.c_str(), playVolume, !wantTransmit);
                        if (keyRadio)
                        {
                            setPttOut(false);
                        }
                        g_isPlayingFile = false;
                        logWarnf("[Playback] %s done: %s", playLabel, path.c_str());
                    }
                    else
                    {
                        logWarnf("[Playback] Cloud download failed: %s", cpr.fileName);
                        StaticJsonDocument<512> terminalDoc;
                        terminalDoc["tm"] = getFormattedUtcTime();
                        terminalDoc["ty"] = "event";
                        terminalDoc["ms"] = wantTransmit
                            ? "[Playback] Cloud transmit download failed"
                            : "[Playback] Playback download failed - cannot play on speaker";
                        terminalDoc["ev"] = wantTransmit ? "play_transmit_failed" : "play_cloud_failed";
                        terminalDoc["file"] = cpr.fileName;
                        terminalDoc["mc"] = getDeviceId();
                        terminalDoc["si"] = getSessionId();
                        String terminalJson;
                        serializeJson(terminalDoc, terminalJson);
                        serialWriteJsonAtomic(terminalJson);
                    }
                    mqtt_clearCommandInProgress();
                }
                else
                {
                    mqtt_clearCommandInProgress();
                }
            }
        }

        // Simplex repeater pending playback (TX after record ends).
        if (appSettings.repeaterEnabled && appSettings.repeaterMode == 1 && g_repeaterSimplexQueue != nullptr)
        {
            RepeaterSimplexRequest rr;
            if (xQueueReceive(g_repeaterSimplexQueue, &rr, 0) == pdTRUE)
            {
                if (rr.path[0] != '\0')
                {
                    if (!appSettings.transmitEnabled)
                    {
                        logWarnf("[Repeater] Simplex requested but TX is disabled; skipping: %s", rr.path);
                    }
                    else
                    {
                        g_isPlayingFile = true;
                        setPttOut(true);
                        (void)playWavFileBlocking(
                            rr.path,
                            static_cast<int16_t>(appSettings.transmitVolume),
                            false);
                        setPttOut(false);
                        g_isPlayingFile = false;
                    }
                }
            }
        }

        // Priority: play one pending beep before processing audio.
        if (g_beepQueue != nullptr)
        {
            BeepRequest req;
            if (xQueueReceive(g_beepQueue, &req, 0) == pdTRUE)
            {
                g_isBeeping = true;
                playBeepBlocking(req);
                g_isBeeping = false;
            }
        }

        // Playback requests (NEXT/PREV). These override live passthrough while playing.
        if (g_playbackQueue != nullptr)
        {
            PlaybackRequest pr;
            if (xQueueReceive(g_playbackQueue, &pr, 0) == pdTRUE)
            {
                int idx = (g_recentCursor >= 0) ? g_recentCursor : static_cast<int>(g_recentHead);
                if (pr.cmd == PlaybackCommand::Next)
                {
                    idx = findNextUnplayedFrom(idx);
                }
                else
                {
                    idx = findPrevAnyFrom(idx);
                }

                if (idx < 0 || g_recent == nullptr || !g_recent[idx].valid)
                {
                    // No messages: two "bad" beeps
                    BeepRequest br;
                    br.lengthMs = 250;
                    br.delayMs = 250;
                    br.count = 2;
                    br.good = false;
                    playBeepBlocking(br);
                }
                else
                {
                    g_recentCursor = idx;
                    g_recent[idx].played = true;

                    // For now: depict "next message" with a short beep, then play.
                    BeepRequest br;
                    br.lengthMs = 200;
                    br.delayMs = 200;
                    br.count = 1;
                    br.good = true;
                    playBeepBlocking(br);
                    g_isPlayingFile = true;
                    if (uploadQueue_lockPendingDir())
                    {
                        const String path = g_recent[idx].path;
                        uploadQueue_unlockPendingDir();
                        (void)playWavFileBlocking(path.c_str());
                    }
                    g_isPlayingFile = false;
                }
            }
        }

        // Notification WAV playback requests (play-at/after received time).
        if (g_wavPlayQueue != nullptr)
        {
            WavPlayRequest wr;
            if (xQueuePeek(g_wavPlayQueue, &wr, 0) == pdTRUE)
            {
                const uint32_t nowMs = millis();
                if (wr.playAtMs == 0 || static_cast<int32_t>(nowMs - wr.playAtMs) >= 0)
                {
                    (void)xQueueReceive(g_wavPlayQueue, &wr, 0);
                    if (wr.path[0] != '\0')
                    {
                        g_isPlayingFile = true;
                        (void)playWavFileBlocking(wr.path);
                        g_isPlayingFile = false;
                    }
                }
            }
        }

        // Morse playback request.
        if (g_morseQueue != nullptr)
        {
            MorseRequest mr;
            if (xQueueReceive(g_morseQueue, &mr, 0) == pdTRUE)
            {
                if (mr.cancel)
                {
                    g_morseCancelFlag = true;
                }
                else
                {
                    g_morseCancelFlag = false;
                    g_isPlayingFile = true;
                    playMorseBlocking(mr);
                    g_isPlayingFile = false;
                    g_morseCancelFlag = false;
                }
            }
        }

    }
#endif

    void monitorAndRecordAudio()
    {
#if defined(ECHO)
        if (stopMode.load() == RecorderStop::Running) serviceAudioOutput();
        // If we are in the inhibit window, drain input and skip sound detection/recording.
        // This prevents startup beeps/WAVs from triggering recordings.
        const uint32_t nowMsInhibit = millis();
        if (g_recordInhibitUntilMs != 0 && static_cast<int32_t>(nowMsInhibit - g_recordInhibitUntilMs) < 0)
        {
            if (isRecording)
            {
                finalizeRecording(false, "startup_inhibit");
            }
            resetSoundDetection();
            clearPreRecordBuffers();
            pcm.discard();
            haveSample = false;
            vTaskDelay(pdMS_TO_TICKS(5));
            return;
        }

#endif

        Pipe::Stamp frame;
        if (!slots) { vTaskDelay(pdMS_TO_TICKS(100)); return; }
        if (!captureTask && !pcm.depth()) captureOne();
        if (!pcm.pop(frame, recordingBuffer))
        {
            vTaskDelay(pdMS_TO_TICKS(4));
            return;
        }
        // A playback boundary invalidates queued input, including a partially read block.
        if (frame.epoch != epoch.load())
        {
            skipped += frame.count;
            return;
        }
        const bool discontinuity = haveSample &&
            (frame.first != expectedSample || frame.faults != lastFault || frame.epoch != streamEpoch);
        if (discontinuity)
        {
            if (isRecording)
                finalizeRecording(recordedBytes != 0, frame.epoch != streamEpoch ? "playback_gap" : "capture_gap");
            clearPreRecordBuffers();
            resetSoundDetection();
#if defined(ECHO)
            setPttOut(false);
#endif
            pipeReport(true);
        }
        lastEndMs = frame.endMs;
        expectedSample = frame.first + frame.count;
        streamEpoch = frame.epoch;
        lastFault = frame.faults;
        haveSample = true;
        const size_t monoSamples = frame.count;
        if (isRecording)
        {
            captureTiming.maxGapMs = std::max(captureTiming.maxGapMs, frame.gapMs);
            captureTiming.lastReadMs = frame.endMs;
            captureTiming.maxReadMs = std::max(captureTiming.maxReadMs, frame.readMs);
        }

#if defined(ECHO)
        // Local speaker or line-out (radio TX) playback of captured input.
        // Duplex repeater TX routes to line-out only (PA off); normal monitoring uses the speaker.
        if (!g_isBeeping && !g_isPlayingFile)
        {
            const bool duplexTransmitMode = appSettings.repeaterEnabled &&
                                            appSettings.repeaterMode == 2 &&
                                            appSettings.transmitEnabled;
            const bool useSpeaker = appSettings.speakerEnabled && !duplexTransmitMode;
            const bool useLineOutOnly = duplexTransmitMode;
            if (useSpeaker || useLineOutOnly)
            {
                static int16_t stereoOut[kMonoBufferSamples * 2];
                const size_t outSamples = std::min(monoSamples, static_cast<size_t>(kMonoBufferSamples));
                for (size_t i = 0; i < outSamples; ++i)
                {
                    const int16_t s = recordingBuffer[i];
                    stereoOut[i * 2] = s;
                    stereoOut[i * 2 + 1] = s;
                }
                if (useLineOutOnly)
                {
                    uint8_t vol = appSettings.transmitVolume;
                    if (vol > 100) vol = 100;
                    kit.setSpeakerActive(false);
                    kit.setMute(false);
                    kit.setVolume(vol);
                }
                // Best-effort write; keep timeout small so recording isn't impacted.
                (void)kit.write(stereoOut, outSamples * 2 * sizeof(int16_t), pdMS_TO_TICKS(10));
                if (useLineOutOnly)
                {
                    kit.setSpeakerActive(true);
                    kit.setMute(!appSettings.speakerEnabled);
                    if (appSettings.speakerEnabled)
                    {
                        kit.setVolume(appSettings.speakerVolume);
                    }
                }
            }
        }
#endif

        const float level = calculateAudioLevel(recordingBuffer, monoSamples);
        const float chunkDb = calculateDb(recordingBuffer, monoSamples);
        const float smoothedDb = pushDbAndGetAverage(chunkDb);
        if (chunkDb > currentRecordingMaxDb)
        {
            currentRecordingMaxDb = chunkDb;
        }
        
        // Calculate peak sample and dynamic range utilization
        float utilizationPercent = 0.0f;
        const int16_t peakSample = calculatePeakSample(recordingBuffer, monoSamples, utilizationPercent);
        
        // Update audio level tracking for VU meter
        portENTER_CRITICAL(&sessionLock);
        currentAudioLevel = level;
        currentAudioDb = smoothedDb;
        if (level < minAudioLevel) minAudioLevel = level;
        if (level > maxAudioLevel) maxAudioLevel = level;
        if (smoothedDb < minAudioDb) minAudioDb = smoothedDb;
        if (smoothedDb > maxAudioDb) maxAudioDb = smoothedDb;
        audioLevelSum += level;
        audioLevelSampleCount++;
        
        // Update peak sample and dynamic range tracking
        currentPeakSample = peakSample;
        currentDynamicRangeUtil = utilizationPercent;
        if (peakSample > maxPeakSample) maxPeakSample = peakSample;
        if (utilizationPercent > maxDynamicRangeUtil) maxDynamicRangeUtil = utilizationPercent;
        portEXIT_CRITICAL(&sessionLock);

        const uint32_t now = frame.endMs;
        const float thresholdDb = appSettings.audio.audioThreshold - 80;
        const bool isSound = (smoothedDb >= thresholdDb) && (level > 0.0f);

#if defined(ECHO)
        // Duplex repeater: key TX as soon as sound starts (line-out already mirrors input).
        if (appSettings.repeaterEnabled && appSettings.repeaterMode == 2 && appSettings.transmitEnabled && !g_isBeeping && !g_isPlayingFile)
        {
            if (isSound)
            {
                setPttOut(true);
            }
        }
#endif

        // WebSocket live PCM: every captured mono chunk including silence/sub-threshold; not gated on isRecording or isSound.
        if (liveAudioFeedEnabled.load(std::memory_order_relaxed) && liveAudioCallback != nullptr)
        {
            liveAudioCallback(recordingBuffer, monoSamples);
        }

        if (recordingPausedForLiveSession.load(std::memory_order_relaxed))
        {
            if (isRecording)
            {
                finalizeRecording(false, "live_audio_pause");
#if defined(ECHO)
                if (appSettings.repeaterEnabled && appSettings.repeaterMode == 2)
                {
                    setPttOut(false);
                }
#endif
            }
            clearPreRecordBuffers();
            return;
        }

#if defined(ECHO)
        if (!mqttLineInRecordingEnabled.load(std::memory_order_relaxed))
        {
            if (isRecording)
            {
                finalizeRecording(false, "mqtt_record_line_in");
                if (appSettings.repeaterEnabled && appSettings.repeaterMode == 2)
                {
                    setPttOut(false);
                }
            }
            clearPreRecordBuffers();
            return;
        }
#endif

        if (frame.muted)
        {
            if (isRecording) finalizeRecording(false, "input_muted");
            clearPreRecordBuffers();
            resetSoundDetection();
            return;
        }
        SampleRequest requested = SampleRequest::Pending;
        if (sampleRequest.compare_exchange_strong(requested, SampleRequest::Starting))
        {
            if (isRecording || system_rebootPending()) sampleRequest.store(SampleRequest::Failed);
            else
            {
                isSampleRecording = true;
                startRecording(smoothedDb, now - uint32_t(monoSamples * 1000 / 8000));
                if (!isRecording) isSampleRecording = false;
                sampleRequest.store(isRecording ? SampleRequest::Started : SampleRequest::Failed);
            }
        }

        if (!isRecording)
        {
            if (!isSound)
            {
#if defined(ECHO)
                // Duplex repeater: if no sound and we're idle, release TX.
                if (appSettings.repeaterEnabled && appSettings.repeaterMode == 2)
                {
                    setPttOut(false);
                }
#endif
                pushPreRecordSamples(recordingBuffer, monoSamples);
                return;
            }
            // This block is appended below, so its first sample is the trigger.
            startRecording(smoothedDb, now - uint32_t(monoSamples * 1000 / 8000));
            if (!isRecording)
            {
                pushPreRecordSamples(recordingBuffer, monoSamples);
                return;
            }
        }

        // Only commit the prefix that fits. The ring must end at the exact
        // split sample when startRecording copies the previous clip's tail.
        const size_t limit = recordingSampleLimit();
        const size_t stored = recordedBytes / sizeof(int16_t);
        const size_t prefix = Pipe::prefix(stored, limit, monoSamples);
        if (prefix)
        {
            appendAudioSamples(recordingBuffer, prefix * sizeof(int16_t));
            if (!isRecording)
            {
                pushPreRecordSamples(recordingBuffer, monoSamples);
                return;
            }
        }
        pushPreRecordSamples(recordingBuffer, prefix);

        if (isSound)
        {
            lastSoundMs = now;
        }

        const unsigned long elapsed = now - recordingStartMs;
        const bool silenceExpired = (elapsed >= appSettings.audio.minRecordingMs) &&
                                    ((now - lastSoundMs) >= appSettings.audio.silenceThresholdMs);

        const size_t clipSamples = recordedBytes / sizeof(int16_t);
        const bool stopForSilence = silenceExpired && !isSampleRecording;
        if (!stopForSilence && clipSamples < limit)
        {
            return;
        }

        // finalizeRecording clears the sample flag and the byte count.
        const bool continueClip = !stopForSilence && isSound && !isSampleRecording;
        const size_t remainder = monoSamples - prefix;
        finalizeRecording(true, stopForSilence ? "silence" : "max_duration");
#if defined(ECHO)
        if (appSettings.repeaterEnabled && appSettings.repeaterMode == 2)
        {
            setPttOut(false);
        }
#endif
        if (continueClip)
        {
            const uint32_t rate = appSettings.audio.sampleRate;
            const unsigned long tailMs = rate ? remainder * 1000UL / rate : 0;
            startRecording(smoothedDb, now - tailMs, clipSamples);
            if (isRecording && remainder)
            {
                appendAudioSamples(recordingBuffer + prefix, remainder * sizeof(int16_t));
            }
        }
        // Keep each input sample in history exactly once, even if opening failed.
        pushPreRecordSamples(recordingBuffer + prefix, remainder);
    }

    uint8_t codecGainLevelFromDb(int gainDb)
    {
        uint8_t bestIndex = 0;
        int bestDiff = gainDb - kCodecGainDbValues[0];
        if (bestDiff < 0)
        {
            bestDiff = -bestDiff;
        }

        for (size_t i = 1; i < kCodecGainLevelCount; ++i)
        {
            int diff = gainDb - kCodecGainDbValues[i];
            if (diff < 0)
            {
                diff = -diff;
            }
            if (diff < bestDiff)
            {
                bestDiff = diff;
                bestIndex = static_cast<uint8_t>(i);
            }
        }

        return bestIndex;
    }

    void applyCodecGainLevel(uint8_t level)
    {
        if (level >= kCodecGainLevelCount)
        {
            level = static_cast<uint8_t>(kCodecGainLevelCount - 1);
        }

        es_mic_gain_t target = kCodecGainEnums[level];
        esp_err_t err = es8388_set_mic_gain(target);
        if (err == ESP_OK)
        {
            lastAppliedGainLevel = level;
            const int8_t gainDb = kCodecGainDbValues[level];
           
        }
         
    }
}

void updateCodecGainFromSettings()
{
    const uint8_t level = codecGainLevelFromDb(appSettings.audio.codecGainDb);

    if (!codecReady)
    {
        return;
    }

    if (lastAppliedGainLevel == level)
    {
        return;
    }

    applyCodecGainLevel(level);
}

void recorder_requestShutdown(const char *reason, bool drainClip)
{
    // Only the winning reboot coordinator publishes a request.
    if (stopMode.load() == RecorderStop::Running)
    {
        stopLabel = reason;
        stopMode.store(drainClip ? RecorderStop::Drain : RecorderStop::Finish);
        return;
    }
    RecorderStop expected = RecorderStop::Drain;
    stopMode.compare_exchange_strong(expected, RecorderStop::Finish);
}

bool recorder_shutdownComplete()
{
    return stopMode.load() == RecorderStop::Parked;
}

void startAudioCodec()
{
    auto cfg = kit.defaultConfig();
    cfg.adc_input = AUDIO_HAL_ADC_INPUT_LINE1;
    cfg.sample_rate = AUDIO_HAL_08K_SAMPLES;
    cfg.sd_active = false;

    codecReady = false;
    lastAppliedGainLevel = 255;

    // AudioKit configures the codec. The application owns the ESP-IDF I2S
    // driver and its RX diagnostics queue for the lifetime of this boot.
    cfg.i2s_active = false;
    codecStage = "codec_init";
    if (!kit.begin(cfg))
    {
        codecResult = ESP_FAIL;
        return;
    }
    const auto port = static_cast<i2s_port_t>(cfg.i2s_num);
    auto config = cfg.i2sConfig();
    auto pins = cfg.i2sPins();
    QueueHandle_t events = nullptr;
    codecStage = "i2s_install";
    codecResult = i2s_driver_install(port, &config, 32, &events);
    if (codecResult != ESP_OK) return;
    codecStage = "i2s_pins";
    codecResult = i2s_set_pin(port, &pins);
    if (codecResult != ESP_OK)
    {
        i2s_driver_uninstall(port);
        return;
    }
    captureEvents = events;
    codecStage = "ready";
    codecReady = true;
#if defined(ECHO)
    recorder_applySpeakerSettings();
#endif
    updateCodecGainFromSettings();
}

#if defined(ECHO)
void recorder_applySpeakerSettings()
{
    if (!codecReady)
    {
        return;
    }

    const bool enabled = appSettings.speakerEnabled;
    uint8_t volume = appSettings.speakerVolume;
    if (volume > 100) volume = 100;

    if (enabled == lastAppliedSpeakerEnabled && volume == lastAppliedSpeakerVolume)
    {
        return;
    }

    lastAppliedSpeakerEnabled = enabled;
    lastAppliedSpeakerVolume = volume;

    kit.setVolume(volume);
    kit.setMute(!enabled);
    logInfof("[Speaker] %s, volume=%u", enabled ? "enabled" : "disabled", static_cast<unsigned>(volume));
}

void recorder_beep(int beepLengthMs, int beepDelayMs, int beepCount, bool beepGood)
{
    if (beepCount <= 0 || beepLengthMs <= 0)
    {
        return;
    }

    ensureBeepQueue();
    if (g_beepQueue == nullptr)
    {
        return;
    }

    BeepRequest req;
    req.lengthMs = beepLengthMs;
    req.delayMs = beepDelayMs;
    req.count = beepCount;
    req.good = beepGood;
    (void)xQueueSend(g_beepQueue, &req, 0);
}

void recorder_requestPlayNextRecording()
{
    ensurePlaybackQueue();
    if (g_playbackQueue == nullptr)
    {
        return;
    }
    PlaybackRequest r;
    r.cmd = PlaybackCommand::Next;
    // Coalesce if user is mashing buttons.
    (void)xQueueOverwrite(g_playbackQueue, &r);
}

void recorder_requestPlayPrevRecording()
{
    ensurePlaybackQueue();
    if (g_playbackQueue == nullptr)
    {
        return;
    }
    PlaybackRequest r;
    r.cmd = PlaybackCommand::Prev;
    // Coalesce if user is mashing buttons.
    (void)xQueueOverwrite(g_playbackQueue, &r);
}

void recorder_requestPlayWavAtOrAfter(const String& wavPath, time_t receivedEpochUtcSeconds)
{
    if (wavPath.length() == 0)
    {
        return;
    }
    ensureWavPlayQueue();
    if (g_wavPlayQueue == nullptr)
    {
        return;
    }

    WavPlayRequest wr;
    memset(&wr, 0, sizeof(wr));
    strncpy(wr.path, wavPath.c_str(), sizeof(wr.path) - 1);
    wr.playAtMs = 0;

    // If time is valid and received time is in the future, delay until that time.
    if (receivedEpochUtcSeconds > 0)
    {
        const time_t nowEpoch = time(nullptr);
        if (nowEpoch > 0 && receivedEpochUtcSeconds > nowEpoch)
        {
            const uint32_t deltaMs = static_cast<uint32_t>(
                std::min<int64_t>(static_cast<int64_t>(receivedEpochUtcSeconds - nowEpoch) * 1000LL, 60LL * 1000LL));
            wr.playAtMs = millis() + deltaMs;
        }
    }

    // Coalesce: overwrite any prior request.
    (void)xQueueOverwrite(g_wavPlayQueue, &wr);
}

void recorder_inhibitRecordingForMs(uint32_t durationMs)
{
    if (durationMs == 0)
    {
        return;
    }
    const uint32_t now = millis();
    const uint32_t until = now + durationMs;
    // Extend only (never shorten) to avoid races with multiple startup sounds.
    if (g_recordInhibitUntilMs == 0 || static_cast<int32_t>(until - g_recordInhibitUntilMs) > 0)
    {
        g_recordInhibitUntilMs = until;
    }
}

void recorder_requestPlayMorse(const String& text, uint16_t wpm, uint16_t toneHz, uint8_t volume, uint8_t repeat)
{
    ensureMorseQueue();
    if (g_morseQueue == nullptr)
    {
        return;
    }

    MorseRequest mr;
    memset(&mr, 0, sizeof(mr));
    mr.cancel = false;
    strncpy(mr.text, text.c_str(), sizeof(mr.text) - 1);
    mr.wpm = wpm;
    mr.toneHz = toneHz;
    mr.volume = volume;
    mr.repeat = repeat;

    (void)xQueueOverwrite(g_morseQueue, &mr);
}

void recorder_cancelMorse()
{
    ensureMorseQueue();
    if (g_morseQueue == nullptr)
    {
        return;
    }
    MorseRequest mr;
    memset(&mr, 0, sizeof(mr));
    mr.cancel = true;
    (void)xQueueOverwrite(g_morseQueue, &mr);
}

bool recorder_playAudioFilePlaceholder(const String& pathOrId)
{
    logWarnf("[Playback] Placeholder: play audio file '%s'", pathOrId.c_str());
    return false;
}

void recorder_requestPlayCloud(const String& fileName)
{
    if (fileName.length() == 0)
    {
        return;
    }
    ensureCloudPlayQueue();
    if (g_cloudPlayQueue == nullptr)
    {
        return;
    }

    CloudPlayRequest cpr;
    memset(&cpr, 0, sizeof(cpr));
    strncpy(cpr.fileName, fileName.c_str(), sizeof(cpr.fileName) - 1);
    cpr.transmit = false;
    (void)xQueueOverwrite(g_cloudPlayQueue, &cpr);
    logWarnf("[Playback] Cloud play queued: %s", cpr.fileName);
}

void recorder_requestPlayTransmit(const String& fileName)
{
    if (fileName.length() == 0)
    {
        return;
    }
    ensureCloudPlayQueue();
    if (g_cloudPlayQueue == nullptr)
    {
        return;
    }

    CloudPlayRequest cpr;
    memset(&cpr, 0, sizeof(cpr));
    strncpy(cpr.fileName, fileName.c_str(), sizeof(cpr.fileName) - 1);
    cpr.transmit = true;
    (void)xQueueOverwrite(g_cloudPlayQueue, &cpr);
    logWarnf("[Playback] Cloud transmit queued: %s", cpr.fileName);
}
#endif

void recordTask(void *pvParameters)
{
    (void)pvParameters;
    
    // Reserve the original history + scratch space before sizing the new queue.
    if (appSettings.audio.preRecordMs) ensurePreRecordBuffers();
    beginPipe();
    pipeReport(true);
    uint32_t watchdogFeedCounter = 0;
    constexpr uint32_t kWatchdogFeedInterval = 20; // Feed every 20 iterations (~20ms)

    while (true)
    {
        const RecorderStop mode = stopMode.load();
        if (mode != RecorderStop::Running)
        {
            SampleRequest request = SampleRequest::Pending;
            sampleRequest.compare_exchange_strong(request, SampleRequest::Failed);
            if (mode == RecorderStop::Finish || !isRecording || !network_hasAnyWiFiCredentials())
            {
                esp_task_wdt_reset();
                stopMode.store(RecorderStop::Finish);
                while (captureTask && !captureParked.load())
                {
                    esp_task_wdt_reset();
                    vTaskDelay(pdMS_TO_TICKS(10));
                }
                // Stop at the current clip boundary. Never start a new clip during shutdown.
                while (isRecording && pcm.depth() && network_hasAnyWiFiCredentials())
                {
                    esp_task_wdt_reset();
                    monitorAndRecordAudio();
                }
                if (isRecording) finalizeRecording(recordedBytes != 0, stopLabel);
                pipeReport(true);
#if defined(ECHO)
                setPttOut(false);
#endif
                stopMode.store(RecorderStop::Parked);
                for (;;)
                {
                    esp_task_wdt_reset();
                    vTaskDelay(pdMS_TO_TICKS(100));
                }
            }
        }
        pipeReport();
        checkRecordingProgress();
        // Recording is independent of upload success or cloud connectivity: with credentials configured,
        // we keep capturing (including SD mode per settings) while files queue in /pending until upload works again.
        // Check if WiFi credentials are configured
        // When in AP mode (no credentials), skip recording entirely and just feed watchdog
        if (!network_hasAnyWiFiCredentials())
        {
            if (accepting.exchange(false))
            {
                epoch += 2;
                pcm.discard();
                clearPreRecordBuffers();
                resetSoundDetection();
                haveSample = false;
            }
            if (isRecording) finalizeRecording(recordedBytes != 0, "wifi_removed");
            // No WiFi credentials - feed watchdog and wait (no recording in AP mode)
            if (++watchdogFeedCounter >= kWatchdogFeedInterval)
            {
                esp_task_wdt_reset();
                watchdogFeedCounter = 0;
            }
            vTaskDelay(pdMS_TO_TICKS(100)); // Wait 100ms when in AP mode
            continue; // Skip monitorAndRecordAudio() - no recording without WiFi credentials
        }
        
        accepting.store(true);
        // WiFi credentials available - proceed with recording
        monitorAndRecordAudio();
        
        // Feed watchdog every 20 iterations (more frequently)
        if (++watchdogFeedCounter >= kWatchdogFeedInterval)
        {
            esp_task_wdt_reset();
            watchdogFeedCounter = 0;
        }
        
        vTaskDelay(pdMS_TO_TICKS(1));
    }
}

void recorder_incrementErrorCount()
{
    const time_t now = time(nullptr);
    portENTER_CRITICAL(&sessionLock);
    updateSessionDay(now);
    sessionErrorCount++;
    portEXIT_CRITICAL(&sessionLock);
}

void recorder_incrementUploadedCount()
{
    const time_t now = time(nullptr);
    portENTER_CRITICAL(&sessionLock);
    updateSessionDay(now);
    sessionUploadedCount++;
    portEXIT_CRITICAL(&sessionLock);
}

RecordingStats recorder_getSessionStats()
{
    RecordingStats stats;
    const time_t now = time(nullptr);
    portENTER_CRITICAL(&sessionLock);
    updateSessionDay(now);
    if (activeClip)
    {
        stats.activeElapsedMs = static_cast<uint32_t>(recordingUptimeMs() - activeStartMs);
        stats.activeBytes = activeBytes;
    }
    stats.recordingCount = sessionRecordingCount;
    stats.totalDurationMs = sessionTotalDurationMs;
    stats.uploadedCount = sessionUploadedCount;
    stats.errorCount = sessionErrorCount;
    portEXIT_CRITICAL(&sessionLock);
    
    return stats;
}

AudioLevelStats recorder_getAudioLevelStats()
{
    AudioLevelStats stats;
    portENTER_CRITICAL(&sessionLock);
    stats.currentLevel = currentAudioLevel;
    stats.currentDb = currentAudioDb;
    stats.minLevel = minAudioLevel;
    stats.maxLevel = maxAudioLevel;
    stats.minDb = minAudioDb;
    stats.maxDb = maxAudioDb;
    if (audioLevelSampleCount > 0) {
        stats.averageLevel = audioLevelSum / static_cast<float>(audioLevelSampleCount);
    }
    stats.peakSample = currentPeakSample;
    stats.dynamicRangeUtil = currentDynamicRangeUtil;
    stats.maxPeakSample = maxPeakSample;
    stats.maxDynamicRangeUtil = maxDynamicRangeUtil;
    portEXIT_CRITICAL(&sessionLock);
    return stats;
}

bool recorder_isRecording()
{
    return isRecording;
}

#if defined(ECHO)
// The caller holds the pending directory lock, as do history insertion and path lookup.
void recorder_updateRecentPath(const String &from, const String &to, time_t epoch)
{
    for (size_t i = 0; g_recent && i < g_recentCap; ++i)
    {
        auto &item = g_recent[i];
        if (item.valid && from == item.path)
        {
            to.toCharArray(item.path, sizeof(item.path));
            item.epoch = epoch;
            break;
        }
    }
}
#endif

time_t recorder_getLastRecordingEpoch()
{
    // The daily statistics reset when UTC first becomes valid. The last
    // recording belongs to this boot independently of those counters.
    portENTER_CRITICAL(&lastRecordingLock);
    const time_t epoch = lastRecordingEpoch;
    const uint64_t start = lastRecordingStartMs;
    portEXIT_CRITICAL(&lastRecordingLock);
    return isEpochValid(epoch) || start == UINT64_MAX ? epoch : calculateEpochFromMillis(start);
}

uint32_t recorder_getLastRecordingDurationMs()
{
    return lastRecordingDurationMs;
}

String recorder_getCurrentRecordingPath()
{
    if (isRecording && isStorageModeSdCard() && currentRecordingPath.startsWith("/pending/")) {
        return currentRecordingPath;
    }
    return String();
}

bool recorder_startSampleRecording()
{
    // SerialTask requests a clip. It never touches the writer or its files.
    if (system_rebootPending() || !codecReady || isRecording || !accepting.load() ||
        recordingPausedForLiveSession.load() || !mqttLineInRecordingEnabled.load()) return false;
    SampleRequest idle = SampleRequest::Idle;
    if (!sampleRequest.compare_exchange_strong(idle, SampleRequest::Pending)) return false;
    const uint32_t start = millis();
    for (;;)
    {
        SampleRequest state = sampleRequest.load();
        if (state == SampleRequest::Started || state == SampleRequest::Failed)
        {
            sampleRequest.store(SampleRequest::Idle);
            return state == SampleRequest::Started;
        }
        if (state == SampleRequest::Pending && uint32_t(millis() - start) > 2000 &&
            sampleRequest.compare_exchange_strong(state, SampleRequest::Idle)) return false;
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(10));
    }
}

void recorder_setLiveAudioCallback(LiveAudioCallback callback)
{
    liveAudioCallback = callback;
}

void recorder_setLiveAudioFeedEnabled(bool enabled)
{
    liveAudioFeedEnabled.store(enabled, std::memory_order_relaxed);
}

void recorder_setRecordingPausedForLiveSession(bool paused)
{
    recordingPausedForLiveSession.store(paused, std::memory_order_relaxed);
}

bool recorder_isRecordingPausedForLiveSession()
{
    return recordingPausedForLiveSession.load(std::memory_order_relaxed);
}

void recorder_setLineInRecordingEnabled(bool enabled)
{
    const bool wasEnabled = mqttLineInRecordingEnabled.exchange(enabled, std::memory_order_relaxed);
    if (wasEnabled == enabled)
    {
        return;
    }
    logWarnf("[Record] MQTT record_line_in -> %s", enabled ? "enabled" : "disabled");
    // RecordTask observes the flag and finalizes the clip itself.
}

bool recorder_isLineInRecordingEnabled()
{
    return mqttLineInRecordingEnabled.load(std::memory_order_relaxed);
}

void recorder_invalidatePendingDirectoryCache()
{
    g_sessionPendingRootEnsured = false;
    g_sessionEnsuredPendingDayDir = String();
}

