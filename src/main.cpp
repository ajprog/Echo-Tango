#include "main.h"
#include "boondock_build_identity.h"

#include <ArduinoJson.h>
#include <SD_MMC.h>
#include <esp_heap_caps.h>
#include <esp_system.h>
#include <esp_attr.h>
#include <esp_task_wdt.h>
#include <esp_timer.h>
#include <atomic>
#include <cstdio>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <time.h>
#include <sys/time.h>
#include <WiFi.h>
#include <cstring>

#include "boondock_server.h"
#include "common.h"
#include "network.h"
#include "recorder.h"
#include "settings.h"
#include "logger.h"
#include "timekeeper.h"
#include "upload_queue.h"
#include "system_assets.h"
#include "nvs.h"
#include "health.h"
#include "networkHandller.h"
#include "sd_bus.h"
#include "sd_firmware_update.h"
#if defined(ECHO)
#include "echo_led.h"
#include "echo_keypad.h"
#include "mqtt_task.h"
#endif

// Retain the last entered runtime shutdown phase across a warm reset.
RTC_NOINIT_ATTR static volatile uint32_t rebootTrace06b;
static constexpr uint32_t traceTag06b = 0xB006AD00u;

// Task handles
TaskHandle_t recordTaskHandle = nullptr;
TaskHandle_t serialTaskHandle = nullptr;
TaskHandle_t maintenanceTaskHandle = nullptr;
TaskHandle_t webServerTaskHandle = nullptr;

#if defined(ECHO)
TaskHandle_t echoLedTaskHandle = nullptr;
TaskHandle_t echoKeypadTaskHandle = nullptr;
#endif

static const char* resetReasonToString(esp_reset_reason_t reason)
{
    switch (reason)
    {
    case ESP_RST_UNKNOWN:
        return "unknown";
    case ESP_RST_POWERON:
        return "Power On";
    case ESP_RST_EXT:
        return "External Reset";
    case ESP_RST_SW:
        return "Software Reset";
    case ESP_RST_PANIC:
        return "Panic";
    case ESP_RST_INT_WDT:
        return "Interrupt Watchdog Timer";
    case ESP_RST_TASK_WDT:
        return "Task Watchdog Timer";
    case ESP_RST_WDT:
        return "Other Watchdog Timer";
    case ESP_RST_DEEPSLEEP:
        return "Deep Sleep";
    case ESP_RST_BROWNOUT:
        return "Power Supply Reset";
    case ESP_RST_SDIO:
        return "SDIO Reset";
    default:
        return "reserved";
    }
}

const char* system_getResetReasonString()
{
    return resetReasonToString(esp_reset_reason());
}

namespace
{
    
    // Memory trend tracking
    struct MemoryTrend {
        uint32_t heapFreeHistory[5] = {0};
        uint32_t minFreeHeapHistory[5] = {0};
        uint32_t largestBlockHistory[5] = {0};
        size_t historyIndex = 0;
        bool historyFilled = false;
    };
    MemoryTrend g_memoryTrend = {};

    void emitMemoryRebootSnapshot(const char *reason, bool heapIntegrity)
    {
        // Use the samples that triggered the reboot, before cleanup can change them.
        // Bypass the regular logger here: it allocates Strings and can write to SD.
        const MemoryTrend &trend = g_memoryTrend;
        constexpr size_t historyCapacity = sizeof(trend.heapFreeHistory) / sizeof(trend.heapFreeHistory[0]);
        const size_t count = trend.historyFilled ? historyCapacity : trend.historyIndex;
        const size_t oldest = trend.historyFilled ? trend.historyIndex : 0;
        const size_t latest = (trend.historyIndex + historyCapacity - 1) % historyCapacity;

        const StorageHealthMetrics storage = health_getStorageHealthMetrics(false);
        char message[160];
        snprintf(message, sizeof(message),
                 "[SafetyReboot] %s: free_heap=%lu min_free_heap=%lu largest_block=%lu bytes",
                 reason, static_cast<unsigned long>(trend.heapFreeHistory[latest]),
                 static_cast<unsigned long>(trend.minFreeHeapHistory[latest]),
                 static_cast<unsigned long>(trend.largestBlockHistory[latest]));

        StaticJsonDocument<JSON_OBJECT_SIZE(24) + 3 * JSON_ARRAY_SIZE(historyCapacity)> doc;
        doc["ty"] = "error";
        doc["ev"] = "memory_reboot_snapshot";
        doc["ms"] = static_cast<const char *>(message);
        doc["uptime_ms"] = millis();
        doc["heap_integrity_ok"] = heapIntegrity;
        doc["critical_free_heap_bytes"] = MEMORY_CRITICAL_HEAP_FREE_KB * 1024;
        doc["critical_min_free_heap_bytes"] = MEMORY_CRITICAL_MIN_FREE_HEAP_KB * 1024;
        doc["critical_largest_block_bytes"] = MEMORY_CRITICAL_LARGEST_BLOCK_KB * 1024;
        doc["heap_sample_interval_ms"] = MEMORY_MONITOR_INTERVAL_MS;
        doc["free_psram_bytes"] = ESP.getFreePsram();
        doc["largest_internal_block_bytes"] = ESP.getMaxAllocHeap();
        doc["dma_free_bytes"] = heap_caps_get_free_size(MALLOC_CAP_DMA);
        doc["dma_largest_block_bytes"] = heap_caps_get_largest_free_block(MALLOC_CAP_DMA);
        doc["recording"] = recorder_isRecording();
        doc["uploading"] = networkHandler_isUploading();
        doc["wifi_connected"] = WiFi.isConnected();
        doc["cloud_path_ok"] = network_isCloudPathOk();
        doc["sd_read_errors"] = storage.readErrorCount;
        doc["sd_write_errors"] = storage.writeErrorCount;
        doc["mc"] = getDeviceId().c_str();
        doc["si"] = getSessionId().c_str();
        JsonArray freeHistory = doc.createNestedArray("free_heap_bytes");
        JsonArray minHistory = doc.createNestedArray("min_free_heap_bytes");
        JsonArray largestHistory = doc.createNestedArray("largest_block_bytes");
        for (size_t i = 0; i < count; ++i)
        {
            const size_t index = (oldest + i) % historyCapacity;
            freeHistory.add(trend.heapFreeHistory[index]);
            minHistory.add(trend.minFreeHeapHistory[index]);
            largestHistory.add(trend.largestBlockHistory[index]);
        }

        char line[1024];
        const size_t length = serializeJson(doc, line, sizeof(line) - 1);
        if (!doc.overflowed() && length < sizeof(line) - 1)
        {
            line[length] = '\n';
            Serial.write(reinterpret_cast<const uint8_t *>(line), length + 1);
        }
        else
        {
            Serial.println(message);
        }
        Serial.flush();
    }

    void logResetReason()
    {
        const esp_reset_reason_t reason = esp_reset_reason();
        logInfof("[Startup] Reset reason: %s", resetReasonToString(reason));
    }

    void cliLog(const char* level, const char* message)
    {
        StaticJsonDocument<256> doc;
        doc["tm"] = getFormattedUtcTime(); // Time as first parameter
        doc["ty"] = "log";
        doc["lv"] = level;
        doc["ms"] = message;
        doc["mc"] = getDeviceId();
        doc["si"] = getSessionId();
        String output;
        serializeJson(doc, output);
        serialWriteJsonAtomic(output);
    }

} // namespace

// Forward declarations
void maintenanceTask(void *pvParameters);
void recordTask(void *pvParameters);
void webServerTask(void *pvParameters);

// Variables to track settings changes
volatile unsigned long g_lastSettingsChangeMs = 0;
volatile bool g_pendingConfigMessage = false;

namespace
{
    // One-way shutdown. The winning caller owns persistence and restart.
    std::atomic<bool> restarting{false};
    esp_timer_handle_t rebootDeadline = nullptr;
    constexpr uint32_t shutdownBudgetMs = 12000;

    void restartDeadline(void *)
    {
        // Never wait for a filesystem or serial mutex on this path.
        rebootTrace06b = traceTag06b | 13u;
        ESP.restart();
    }

    void restartRuntime(const char *reason, bool saveSettings, bool drainClip)
    {
        if (restarting.exchange(true)) return;
        rebootTrace06b = traceTag06b | 1u;
        const bool watched = esp_task_wdt_status(nullptr) == ESP_OK;
        const uint32_t start = millis();
        const uint32_t drainMs = drainClip ?
            std::min<uint32_t>(appSettings.audio.maxRecordingMs, 180000u) + 2000u : 0u;
        const uint32_t budget = drainMs + shutdownBudgetMs;
        // Reserve three extra seconds for persistence. The timer also covers
        // a blocked settings save or logger flush after both workers finish.
        const bool armed = rebootDeadline &&
            esp_timer_start_once(rebootDeadline, (budget + 3000ULL) * 1000ULL) == ESP_OK;
        networkHandler_requestShutdown();
        recorder_requestShutdown(reason, drainClip);
        rebootTrace06b = traceTag06b | 2u;

        bool forced = !drainClip;
        while (true)
        {
            const bool recordingDone = !recordTaskHandle || recorder_shutdownComplete();
            const bool networkDone = !networkTaskHandle || networkHandler_shutdownComplete();
            if (recordingDone && networkDone) break;
            const uint32_t elapsed = millis() - start;
            if (!forced && elapsed >= drainMs)
            {
                recorder_requestShutdown(reason, false);
                forced = true;
            }
            // An idle recorder must not prolong a stalled network shutdown.
            if (elapsed >= budget || (recordingDone && elapsed >= shutdownBudgetMs))
            {
                rebootTrace06b = traceTag06b | (!recordingDone ? 11u : 12u);
                ESP.restart();
                return;
            }
            rebootTrace06b = traceTag06b | (recordingDone ? 6u : 4u);
            if (watched) esp_task_wdt_reset();
            vTaskDelay(pdMS_TO_TICKS(20));
        }

        if (armed)
        {
            // Put a short independent ceiling on the last blocking operations.
            if (drainMs && esp_timer_stop(rebootDeadline) == ESP_OK)
            {
                if (esp_timer_start_once(rebootDeadline, 5000000ULL) != ESP_OK)
                {
                    restartDeadline(nullptr);
                    return;
                }
            }
            if (saveSettings)
            {
                rebootTrace06b = traceTag06b | 7u;
                settings_clearDebounce();
                settings_save();
            }
            rebootTrace06b = traceTag06b | 8u;
            logger_flush();
            rebootTrace06b = traceTag06b | 9u;
            cliLog("info", "[RebootDiag] workers stopped");
            Serial.flush();
        }
        rebootTrace06b = traceTag06b | (armed ? 10u : 14u);
        ESP.restart();
    }
}

bool system_rebootPending()
{
    return restarting.load();
}

void system_restartAfterResponse()
{
    // Web, OTA and factory reset callers already handled persistence.
    restartRuntime("system_reboot", false, false);
}

void system_safetyReboot(const char* reason)
{
    (void)reason;
    g_healthMetrics.safetyRebootCount++;
    g_healthMetrics.lastSafetyRebootMs = millis();
    restartRuntime("safety_reboot", true, false);
}

void checkMemorySafety()
{
    const uint32_t heapFree = ESP.getFreeHeap();
    const uint32_t minFreeHeap = ESP.getMinFreeHeap();
    const uint32_t largestFreeBlock = heap_caps_get_largest_free_block(MALLOC_CAP_DEFAULT);
    const bool heapIntegrity = heap_caps_check_integrity_all(true);
    
    constexpr uint32_t kCriticalHeapFree = MEMORY_CRITICAL_HEAP_FREE_KB * 1024;
    constexpr uint32_t kCriticalMinFreeHeap = MEMORY_CRITICAL_MIN_FREE_HEAP_KB * 1024;
    constexpr uint32_t kCriticalLargestBlock = MEMORY_CRITICAL_LARGEST_BLOCK_KB * 1024;
    
    // Update memory trend tracking
    g_memoryTrend.heapFreeHistory[g_memoryTrend.historyIndex] = heapFree;
    g_memoryTrend.minFreeHeapHistory[g_memoryTrend.historyIndex] = minFreeHeap;
    g_memoryTrend.largestBlockHistory[g_memoryTrend.historyIndex] = largestFreeBlock;
    g_memoryTrend.historyIndex = (g_memoryTrend.historyIndex + 1) % 5;
    if (g_memoryTrend.historyIndex == 0)
    {
        g_memoryTrend.historyFilled = true;
    }
    
    const char *reason = nullptr;
    static bool previousPressure = false;
    if (!heapIntegrity)
    {
        reason = "heap_corruption";
    }
    else if (heapFree < kCriticalHeapFree)
    {
        reason = "low_heap_free";
    }
    else if (largestFreeBlock < kCriticalLargestBlock)
    {
        reason = "severe_fragmentation";
    }

    // A healthy heap can dip while Wi-Fi and TCP buffers are in use. Confirm
    // current pressure at the next sample. The lifetime minimum cannot recover.
    const bool shouldReboot = reason != nullptr &&
        (!heapIntegrity || heapFree < kCriticalMinFreeHeap || previousPressure);
    previousPressure = reason != nullptr;
    if (shouldReboot)
    {
        emitMemoryRebootSnapshot(reason, heapIntegrity);
        system_safetyReboot(reason);
    }
}

namespace
{
    // Helper function to output JSON to Serial directly (assumes mutex is already held or not needed)
    void outputJsonToSerialDirect(const String& jsonOutput)
    {
        if (jsonOutput.length() == 0)
        {
            return;
        }
        
        // Add newline if not present
        String messageToSend = jsonOutput;
        if (!messageToSend.endsWith("\n") && !messageToSend.endsWith("\r\n"))
        {
            messageToSend += "\n";
        }
        
        Serial.write(reinterpret_cast<const uint8_t*>(messageToSend.c_str()), messageToSend.length());
    }
    
    // Helper function to output JSON to Serial with mutex protection
    void outputJsonToSerial(const String& jsonOutput)
    {
        if (jsonOutput.length() == 0)
        {
            return;
        }
        
        // Acquire Serial mutex to prevent interleaving with CLI command output
        // Wait up to 5 seconds to allow CLI commands to complete first
        SemaphoreHandle_t serialMutex = settings_getSerialMutex();
        bool mutexAcquired = false;
        
        if (serialMutex != nullptr)
        {
            mutexAcquired = (xSemaphoreTake(serialMutex, pdMS_TO_TICKS(50)) == pdTRUE);
        }
        
        // Only send if we acquired mutex or mutex is not available (fallback)
        if (mutexAcquired || serialMutex == nullptr)
        {
            outputJsonToSerialDirect(jsonOutput);
        }
        
        // Release mutex if we acquired it
        if (mutexAcquired && serialMutex != nullptr)
        {
            xSemaphoreGive(serialMutex);
        }
    }
}

static void addBuildIdentity(JsonObject doc)
{
    doc["fwGit"] = BOONDOCK_BUILD_COMMIT;
#if BOONDOCK_BUILD_DIRTY < 0
    doc["fwDirty"] = nullptr;
#else
    doc["fwDirty"] = BOONDOCK_BUILD_DIRTY != 0;
#endif
    doc["fwBuilt"] = BOONDOCK_BUILD_UTC;
}

void sendConfigMessage(bool mutexAlreadyHeld)
{
    // First message: Recorder settings
    DynamicJsonDocument recorderDoc(1024);
    recorderDoc["tm"] = getFormattedUtcTime(); // Time as first parameter
    recorderDoc["ty"] = "config";
    recorderDoc["ath"] = appSettings.audio.audioThreshold;
    recorderDoc["mrm"] = appSettings.audio.minRecordingMs;
    recorderDoc["xrm"] = appSettings.audio.maxRecordingMs;
    recorderDoc["stm"] = appSettings.audio.silenceThresholdMs;
    recorderDoc["prm"] = appSettings.audio.preRecordMs;
    recorderDoc["cg"] = appSettings.audio.codecGainDb;
#if defined(BOONDOCK_HAS_RECORD_INPUT_CHANNEL)
    recorderDoc["ric"] = appSettings.audio.recordInputChannel;
#endif
    recorderDoc["is"] = appSettings.audio.sampleRate;
    recorderDoc["rsc"] = appSettings.sdCard.recordToSdCard;
    recorderDoc["mc"] = getDeviceId();
    recorderDoc["si"] = getSessionId();
    
    String recorderJsonOutput;
    serializeJson(recorderDoc, recorderJsonOutput);
    
    // Send recorder config event
    DynamicJsonDocument recorderEventData(1024);
    recorderEventData["message"] = "Recorder Configuration";
    recorderEventData["config"] = recorderDoc;
    String recorderEventMessage;
    serializeJson(recorderEventData, recorderEventMessage);
    // sendEvent("config", recorderEventMessage);
    
    // Second message: General settings
    DynamicJsonDocument generalDoc(1024);
    generalDoc["tm"] = getFormattedUtcTime(); // Time as first parameter
    generalDoc["ty"] = "config";
    generalDoc["fw"] = FIRMWARE;
    addBuildIdentity(generalDoc.as<JsonObject>());
    
    if (appSettings.wifi[0].ssid && strlen(appSettings.wifi[0].ssid) > 0)
    {
        generalDoc["ss"] = String(appSettings.wifi[0].ssid);
    }
    else
    {
        generalDoc["ss"] = "";
    }
    
    generalDoc["rte"] = appSettings.rtc.enabled;
    generalDoc["wtp"] = appSettings.wifiTxPower;
    generalDoc["mc"] = getDeviceId();
    generalDoc["si"] = getSessionId();
    
    String generalJsonOutput;
    serializeJson(generalDoc, generalJsonOutput);
    
    // Send general config event
    DynamicJsonDocument generalEventData(1024);
    generalEventData["message"] = "General Configuration";
    generalEventData["config"] = generalDoc;
    String generalEventMessage;
    serializeJson(generalEventData, generalEventMessage);
    // sendEvent("config", generalEventMessage);
    
    // Acquire Serial mutex to prevent interleaving with CLI command output.
    // Skip acquisition if caller already holds it (e.g., from serial command handler).
    SemaphoreHandle_t serialMutex = settings_getSerialMutex();
    bool mutexAcquired = mutexAlreadyHeld;
    
    if (!mutexAlreadyHeld && serialMutex != nullptr)
    {
        mutexAcquired = (xSemaphoreTake(serialMutex, pdMS_TO_TICKS(50)) == pdTRUE);
    }
    
    // Only send if we acquired mutex or mutex is not available (fallback)
    if (!mutexAcquired && serialMutex != nullptr)
    {
        // If mutex acquisition fails after timeout, skip serial output to avoid indefinite blocking
        return;
    }
    
    outputJsonToSerialDirect(recorderJsonOutput);
    outputJsonToSerialDirect(generalJsonOutput);
    
    // Release mutex only if we acquired it (not if caller already held it)
    if (!mutexAlreadyHeld && mutexAcquired && serialMutex != nullptr)
    {
        xSemaphoreGive(serialMutex);
    }
}

void sendHealthMessage(bool mutexAlreadyHeld)
{
    auto formatSizeString = [](int64_t bytes) -> String {
        if (bytes < 1024) {
            return String(bytes) + "B";
        } else if (bytes < 1024 * 1024) {
            double kb = static_cast<double>(bytes) / 1024.0;
            char buffer[32];
            snprintf(buffer, sizeof(buffer), "%.2fK", kb);
            return String(buffer);
        } else {
            double mb = static_cast<double>(bytes) / (1024.0 * 1024.0);
            char buffer[32];
            snprintf(buffer, sizeof(buffer), "%.2fM", mb);
            return String(buffer);
        }
    };
    
    // Acquire Serial mutex to prevent interleaving with CLI command output
    // Skip mutex acquisition if caller already holds it (e.g., from serial command handler)
    // Wait up to 5 seconds to allow CLI commands to complete first
    SemaphoreHandle_t serialMutex = settings_getSerialMutex();
    bool mutexAcquired = mutexAlreadyHeld;
    
    if (!mutexAlreadyHeld && serialMutex != nullptr)
    {
        mutexAcquired = (xSemaphoreTake(serialMutex, pdMS_TO_TICKS(50)) == pdTRUE);
    }
    
    // Only send if we acquired mutex or mutex is not available (fallback)
    if (!mutexAcquired && serialMutex != nullptr)
    {
        // If mutex acquisition fails after timeout, skip output to avoid indefinite blocking
        return;
    }
    
    // First message: System health (RAM, Heap, WiFi, etc.)
    DynamicJsonDocument systemDoc(1024);
    systemDoc["tm"] = getFormattedUtcTime(); // Time as first parameter
    systemDoc["ty"] = "health";
    
    // Storage info
    systemDoc["st"] = isRecordingModeSdCard() ? "SD" : "PSRAM";
    systemDoc["sd"] = isStorageModeSdCard();
    
    // Memory info
    uint32_t heapFree = ESP.getFreeHeap();
    uint32_t heapTotal = ESP.getHeapSize();
    systemDoc["ht"] = formatSizeString(static_cast<int64_t>(heapTotal));
    systemDoc["hf"] = formatSizeString(static_cast<int64_t>(heapFree));
    
    // Time validity info (keep existing field but with different name to avoid conflict)
    systemDoc["tv"] = timeKeeper().timeIsValid();
    
    // WiFi info
    systemDoc["wi"] = WiFi.isConnected();
    // Cloud path: recent TCP success to API (STA can be up while cloud is unreachable)
    systemDoc["cp"] = network_isCloudPathOk();
    if (WiFi.isConnected())
    {
        systemDoc["ip"] = WiFi.localIP().toString();
        systemDoc["ri"] = WiFi.RSSI();
    }
    else
    {
        systemDoc["ip"] = "";
        systemDoc["ri"] = 0;
    }
    
    // Uptime
    systemDoc["ut"] = static_cast<int64_t>(millis() / 1000);
    
    systemDoc["mc"] = getDeviceId();
    systemDoc["si"] = getSessionId();
    
    String systemJsonOutput;
    serializeJson(systemDoc, systemJsonOutput);
    outputJsonToSerialDirect(systemJsonOutput);
    
    // Second message: Recording health (recording stats, upload stats, etc.)
    DynamicJsonDocument recordingDoc(1024);
    recordingDoc["tm"] = getFormattedUtcTime(); // Time as first parameter
    recordingDoc["ty"] = "health";
    
    // Recording and upload stats
    RecordingStats sessionStats = recorder_getSessionStats();
    recordingDoc["rec_ms"] = sessionStats.activeElapsedMs;
    recordingDoc["rec_bytes"] = sessionStats.activeBytes;
    recordingDoc["rc"] = sessionStats.recordingCount;
    recordingDoc["uc"] = sessionStats.uploadedCount;
    recordingDoc["pq"] = system_getUploadQueueSize();
    recordingDoc["td"] = static_cast<int>(sessionStats.totalDurationMs / 1000);
    
    // API latency metrics
    SystemHealthMetrics metrics = health_getHealthMetrics();
    recordingDoc["am"] = metrics.apiMinResponseTimeMs;
    recordingDoc["ax"] = metrics.apiMaxResponseTimeMs;
    recordingDoc["aa"] = metrics.apiAverageResponseTimeMs;
    
    // Yearly summary from SD card (if loaded)
    if (metrics.yearlySummary.loaded)
    {
        recordingDoc["yr"] = metrics.yearlySummary.year;
        recordingDoc["yf"] = metrics.yearlySummary.totalFiles;
        recordingDoc["ys"] = formatSizeString(static_cast<int64_t>(metrics.yearlySummary.totalSizeBytes));
        recordingDoc["yh"] = static_cast<uint32_t>(metrics.yearlySummary.totalDurationMs / 3600000);
        recordingDoc["ym"] = metrics.yearlySummary.monthsWithRecordings;
        recordingDoc["yd"] = metrics.yearlySummary.totalDaysWithRecordings;
    }
    
    recordingDoc["mc"] = getDeviceId();
    recordingDoc["si"] = getSessionId();
    
    String recordingJsonOutput;
    serializeJson(recordingDoc, recordingJsonOutput);
    outputJsonToSerialDirect(recordingJsonOutput);
    
    // Release mutex only if we acquired it (not if caller already held it)
    if (!mutexAlreadyHeld && mutexAcquired && serialMutex != nullptr)
    {
        xSemaphoreGive(serialMutex);
    }
}

void webServerTask(void *pvParameters)
{
    (void)pvParameters;
    
    constexpr TickType_t kActivePollDelay = pdMS_TO_TICKS(10);   // 10ms when clients are active
    constexpr TickType_t kIdlePollDelay = pdMS_TO_TICKS(100);    // 100ms when no clients (10x slower)
    uint32_t watchdogFeedCounter = 0;
    constexpr uint32_t kWatchdogFeedInterval = 20; // Feed every 20 iterations (~200ms-2s depending on delay)
    
    while (true)
    {
        // Feed watchdog BEFORE potentially blocking operations
        if (++watchdogFeedCounter >= kWatchdogFeedInterval)
        {
            esp_task_wdt_reset();
            watchdogFeedCounter = 0;
        }
        
        // The web task owns dashboard teardown and AP setup service as well as polling.
        boondock_server_loop();
        vTaskDelay(boondock_server_hasClient() ? kActivePollDelay : kIdlePollDelay);
    }
}

// Owned by serialTask. A lost client must not leave continuous output enabled.
namespace {
    bool streamLevels = false;
    uint32_t renewedAt, sampledAt;
    float levels[10];
    uint16_t recordingBits, clippingBits;
    unsigned sampleCount;
}

void setSerialAudio(bool enabled)
{
    if (!streamLevels || !enabled) sampleCount = 0;
    streamLevels = enabled;
    renewedAt = millis();
}

static void pollSerialAudio(uint32_t now)
{
    if (!streamLevels) return;
    if (now - renewedAt >= 30000) {
        setSerialAudio(false);
        return;
    }
    if (now - sampledAt < 100) return;
    if (now - sampledAt > 300) sampleCount = 0;
    sampledAt = now;
    const auto stats = recorder_getAudioLevelStats();
    if (!sampleCount) recordingBits = clippingBits = 0;
    levels[sampleCount] = static_cast<int>(stats.currentDb * 100) / 100.0f;
    if (recorder_isRecording()) recordingBits |= 1u << sampleCount;
    if (stats.dynamicRangeUtil >= 100) clippingBits |= 1u << sampleCount;
    if (++sampleCount < 10) return;
    sampleCount = 0;

    StaticJsonDocument<512> doc;
    doc["ty"] = "audio";
    doc["mc"] = getDeviceId();
    doc["ath"] = appSettings.audio.audioThreshold;
    doc["rec"] = recordingBits;
    doc["clip"] = clippingBits;
    JsonArray samples = doc.createNestedArray("db");
    for (float db : levels) samples.add(db);
    auto mutex = settings_getSerialMutex();
    if (mutex && xSemaphoreTake(mutex, 0) == pdTRUE) {
        serializeJson(doc, Serial);
        Serial.println();
        xSemaphoreGive(mutex);
    }
}

void serialTask(void *pvParameters)
{
    (void)pvParameters;
    
    unsigned long lastShortStatusMs = 0;
    const unsigned long kShortStatusIntervalMs = THIRTY_SECONDS_MS;
    
    static bool configMessageSentOnStartup = false;
    unsigned long lastPeriodicConfigMs = 0;
    const unsigned long kPeriodicConfigIntervalMs = ONE_MINUTE_MS;
    
    uint32_t watchdogFeedCounter = 0;
    constexpr uint32_t kWatchdogFeedInterval = 100; // Feed every 100 iterations (~1 second)
    
    while (true)
    {
        // Feed watchdog BEFORE potentially blocking operations (like settings_processSerial)
        // This prevents watchdog timeout if command processing takes a long time
        if (++watchdogFeedCounter >= kWatchdogFeedInterval)
        {
            esp_task_wdt_reset();
            watchdogFeedCounter = 0;
        }
        
        if (system_rebootPending())
        {
            esp_task_wdt_reset();
            vTaskDelay(pdMS_TO_TICKS(100));
            continue;
        }
        settings_processSerial();

        /* Feeding watchdog again here after processing serial commands, in case there were multiple commands or a long-running command that could 
        approach the watchdog timeout. This ensures we reset the watchdog both before and after potentially time-consuming operations. */
        esp_task_wdt_reset();

        unsigned long now = millis();

#if defined(ECHO)
        // Keypad-driven message navigation playback (SD recordings).
        static unsigned long lastNavRequestMs = 0;
        constexpr unsigned long kNavCooldownMs = 300;
        if (echoKeypad_consumeNextPressed() && (now - lastNavRequestMs >= kNavCooldownMs))
        {
            recorder_requestPlayNextRecording();
            lastNavRequestMs = now;
        }
        if (echoKeypad_consumePrevPressed() && (now - lastNavRequestMs >= kNavCooldownMs))
        {
            recorder_requestPlayPrevRecording();
            lastNavRequestMs = now;
        }
#endif
        
        pollSerialAudio(now);

        // Check if WiFi credentials are configured before sending periodic messages
        bool hasWiFiCredentials = network_hasAnyWiFiCredentials();
        
        // Only send config messages if WiFi credentials are configured
        if (hasWiFiCredentials)
        {
            if (!configMessageSentOnStartup)
            {
                sendConfigMessage();
                configMessageSentOnStartup = true;
                lastPeriodicConfigMs = now;
            }
            
            if (g_pendingConfigMessage && (g_lastSettingsChangeMs > 0) && (now - g_lastSettingsChangeMs >= 5000))
            {
                sendConfigMessage();
                g_pendingConfigMessage = false;
                g_lastSettingsChangeMs = 0;
                lastPeriodicConfigMs = now;
            }
            
            if (configMessageSentOnStartup && 
                (now - lastPeriodicConfigMs >= kPeriodicConfigIntervalMs))
            {
                sendConfigMessage();
                lastPeriodicConfigMs = now;
            }
        }
        
        // Only send short status messages if WiFi credentials are configured
        if (hasWiFiCredentials && (lastShortStatusMs == 0 || (now - lastShortStatusMs >= kShortStatusIntervalMs)))
        {
                // Acquire Serial mutex to prevent interleaving with CLI command output
                // Wait up to 5 seconds to allow CLI commands to complete first
                SemaphoreHandle_t serialMutex = settings_getSerialMutex();
                if (serialMutex != nullptr)
                {
                    if (xSemaphoreTake(serialMutex, pdMS_TO_TICKS(50)) == pdTRUE)
                    {
                        DynamicJsonDocument doc(512);
                        doc["tm"] = getFormattedUtcTime(); // Time as first parameter
                        doc["ty"] = "short";
                        doc["rg"] = recorder_isRecording();
                        doc["ug"] = system_isUploading();
                        
                        AudioLevelStats audioStats = recorder_getAudioLevelStats();
                        doc["cd"] = static_cast<int>(audioStats.currentDb * 100.0) / 100.0;
                        doc["mi"] = static_cast<int>(audioStats.minDb * 100.0) / 100.0;
                        doc["mx"] = static_cast<int>(audioStats.maxDb * 100.0) / 100.0;
                        
                        // Move mc and si to the end
                        doc["mc"] = getDeviceId();
                        doc["si"] = getSessionId();
                        
                        String jsonOutput;
                        serializeJson(doc, jsonOutput);
                        outputJsonToSerialDirect(jsonOutput);
                        
                        xSemaphoreGive(serialMutex);
                        lastShortStatusMs = now;
                    }
                    // If mutex acquisition fails after timeout, skip this status message
                    // This prevents indefinite blocking if something goes wrong
                }
        }
        
        vTaskDelay(pdMS_TO_TICKS(50));
    }
}

bool system_rebootFromCli()
{
    restartRuntime("cli_reboot", true, false);
    return true;
}

void system_requestGracefulReboot(const char* reason)
{
    network_clearCloudPathFullRebootDue();
    // Use static labels even when the caller supplies a temporary buffer.
    const char *label = reason && strcmp(reason, "mqtt_reboot") == 0 ? "mqtt_reboot" :
                        reason && strcmp(reason, "cloud_path_60min") == 0 ? "cloud_path_60min" : "graceful_reboot";
    restartRuntime(label, true, true);
}

void setup()
{
    const uint32_t previousTrace = rebootTrace06b;
    rebootTrace06b = 0;
    Serial.begin(115200);
    esp_timer_create_args_t timerArgs = {};
    timerArgs.callback = restartDeadline;
    timerArgs.name = "reboot-limit";
    if (esp_timer_create(&timerArgs, &rebootDeadline) != ESP_OK)
        rebootDeadline = nullptr;
    
    delay(200);
    Serial.println("[DIAGNOSTIC] Entered setup()");
    Serial.flush();

    // Initialize task watchdog timer (30 second timeout, panic on timeout)
    esp_err_t wdtResult = esp_task_wdt_init(30, true);
    if (wdtResult != ESP_OK)
    {
        // Can't use logger here yet, use Serial
        Serial.printf("[FATAL] Failed to initialize task watchdog timer (error: %d)\n", wdtResult);
        // System can continue but without watchdog protection
    }
    
    constexpr unsigned long kSerialReadyTimeoutMs = 200;
    const unsigned long serialStartMs = millis();
    
    while (!Serial && (millis() - serialStartMs) < kSerialReadyTimeoutMs)
    {
        delay(10);
    }
    
    const unsigned long elapsed = millis() - serialStartMs;
    if (elapsed < 50)
    {
        delay(50 - elapsed);
    }
    
    // Prefer PSRAM for ordinary allocations larger than this threshold.
    // Explicit DMA/internal-capability requests retain their existing behavior.
    constexpr size_t kPsramMallocThreshold = 1024;
    if (heap_caps_get_total_size(MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT) != 0)
    {
        heap_caps_malloc_extmem_enable(kPsramMallocThreshold);
        Serial.printf("[PSRAMPolicy] malloc_internal_preferred_max=%u bytes\n",
                      static_cast<unsigned>(kPsramMallocThreshold));
    }
    else
    {
        Serial.println("[PSRAMPolicy] No PSRAM heap; allocation policy unchanged");
    }

    sd_bus::init();
    logger_begin();
    logResetReason();

#if defined(ECHO)
    // Start ECHO-only LED/keypad early so the user sees startup animation immediately.
    // These tasks are compile-time gated and do not exist in TANGO builds.
    {
        BaseType_t ledTaskResult = xTaskCreatePinnedToCore(
            echoLedTask,
            "EchoLedTask",
            kEchoLedTaskStackSize,
            nullptr,
            2,
            &echoLedTaskHandle,
            1);
        if (ledTaskResult != pdPASS)
        {
            logErrorf("[Startup] Failed to create EchoLedTask");
            echoLedTaskHandle = nullptr;
        }

        BaseType_t keypadTaskResult = xTaskCreatePinnedToCore(
            echoKeypadTask,
            "EchoKeypadTask",
            kEchoKeypadTaskStackSize,
            nullptr,
            1,
            &echoKeypadTaskHandle,
            0);
        if (keypadTaskResult != pdPASS)
        {
            logErrorf("[Startup] Failed to create EchoKeypadTask");
            echoKeypadTaskHandle = nullptr;
        }
    }
#endif

    // Check memory availability after logger initialization
    const uint32_t freeHeap = ESP.getFreeHeap();
    constexpr uint32_t kCriticalStartupHeap = 50 * 1024; // 50KB minimum
    if (freeHeap < kCriticalStartupHeap)
    {
        logFatalf("[Startup] CRITICAL: Insufficient heap memory (%u bytes) - system may be unstable", freeHeap);
    }
    
    // Initialize session ID early (before any messages are sent)
    initializeSessionId();
    
    if (!nvs_begin())
    {
        logFatalf("[Startup] Failed to initialize NVS - settings persistence unavailable");
        // System can continue but with degraded functionality
    }
    
    if (!settings_begin())
    {
        logFatalf("[Startup] Failed to initialize settings - device configuration unavailable");
        // System may continue with defaults, but this is a critical failure
    }
    
    // Always send INIT message in JSON format with reboot reason in message text
    const esp_reset_reason_t reason = esp_reset_reason();
    const char* reasonStr = resetReasonToString(reason);
    StaticJsonDocument<640> initDoc;
    initDoc["tm"] = getFormattedUtcTime(); // Time as first parameter
    initDoc["ty"] = "log";
    initDoc["lv"] = "info";
    String initMsg = "INIT - Reset reason: ";
    initMsg += reasonStr;
    initMsg += " (";
    initMsg += String(static_cast<int>(reason));
    initMsg += ")";
    initDoc["ms"] = initMsg;
    initDoc["rr"] = reasonStr;
    initDoc["previous_cli_stage"] =
        reason != ESP_RST_POWERON && (previousTrace & 0xffffff00u) == traceTag06b
            ? unsigned(previousTrace & 255u) : 0u;
    initDoc["fw"] = FIRMWARE;
    addBuildIdentity(initDoc.as<JsonObject>());
    initDoc["mc"] = getDeviceId();
    initDoc["si"] = getSessionId();
    String initOutput;
    serializeJson(initDoc, initOutput);
    serialWriteJsonAtomic(initOutput);

    timeKeeper().begin();

    startAudioCodec();

    if (storage_begin())
    {
        if (isStorageModeSdCard())
            sdFirmwareUpdateAtBoot();

        //Initialize in-memory queue PSRAM even if SD card is available.
        psramQueue_begin();

        // Initialize filesystem-based queue
        uploadQueue_begin();

        // Clean up one .tmp file in SD card mode (move to /trash)
        // Remaining files will be cleaned up by overnight maintenance
        if (isStorageModeSdCard()) {
            uploadQueue_cleanupOneTempFile();
        }
    }
    else
    {
        logFatalf("[Startup] CRITICAL: No storage available (SD card failed and PSRAM unavailable) - device cannot record");
        // System can continue but cannot record
    }
    
    // Identify this boot in the SD log before attempting Wi-Fi connections.
    if (isStorageModeSdCard())
    {
        logFileInfof("[Startup] firmware=%s mac=%s session=%s reset=%s (%d)",
                     FIRMWARE, getDeviceId().c_str(), getSessionId().c_str(),
                     reasonStr, static_cast<int>(reason));
    }

    // Log startup errors for SD card and WiFi
    if (isSdCardPermanentlyDisabled())
    {
        logErrorf("[Startup] ERROR: SD card not found or failed - using PSRAM mode");
        
        // Check if PSRAM is also unavailable
        #ifdef ESP32
        if (ESP.getPsramSize() == 0 || ESP.getFreePsram() == 0)
        {
            logFatalf("[Startup] CRITICAL: SD card failed and PSRAM unavailable - device cannot record");
        }
        #endif
    }
    
    bool hasWiFiCredentials = network_hasAnyWiFiCredentials();
    if (!hasWiFiCredentials)
    {
        logErrorf("[Startup] ERROR: No WiFi credentials configured");
    }

    // Start recording task (will be paused if no WiFi credentials)
    BaseType_t recordTaskResult = xTaskCreatePinnedToCore(
        recordTask,
        "RecordTask",
        8192,
        nullptr,
        2,
        &recordTaskHandle,
        1);

    if (recordTaskResult != pdPASS)
    {
        logFatalf("[Startup] Failed to create record task");
    }
    else
    {
        esp_task_wdt_add(recordTaskHandle);
        health_initTaskHealth(g_healthMetrics.recordTaskHealth, "RecordTask", recordTaskHandle, 8192);

        // RecordTask will check for WiFi credentials and feed watchdog in AP mode
        // No need to suspend it - it will idle and feed watchdog when no credentials
    }

    // Initialize network based on WiFi credentials
    if (hasWiFiCredentials)
    {
        logDebugf("[Startup] Initializing network...");
        network_prepare();
#if defined(ECHO)
        mqtt_task_begin();
#endif
    }
    else
    {
        // No WiFi credentials - start AP mode for configuration
        logInfof("[Startup] No WiFi credentials - starting Access Point mode");
        boondock_server_startAPMode();
    }

    // Boot notification (ECHO speaker): prefer SD-cached boot.wav, otherwise fall back to a short "good" beep.
    // This is queued to run on the recorder task (AudioKit context).
#if defined(ECHO)
    {
        const String bootWav = system_assets_localBootWavPath();
        if (isStorageModeSdCard() && bootWav.length() > 0 && sd_bus::exists(bootWav))
        {
            // Prevent the recorder from triggering on startup audio (speaker output can leak into mic).
            // We don't know WAV duration here, so use a conservative small window.
            recorder_inhibitRecordingForMs(6000);
            recorder_requestPlayWavAtOrAfter(bootWav, 0);
        }
        else
        {
            // Two short beeps; inhibit slightly longer than the beep sequence.
            recorder_inhibitRecordingForMs(static_cast<uint32_t>((120 + 60) * 2 + 500));
            recorder_beep(120, 60, 2, true);
        }
    }
#endif

    if (hasWiFiCredentials)
    {
        logDebugf("[Startup] Starting NetworkTask (upload + events)...");
        networkHandler_init();
        if (networkTaskHandle != nullptr)
        {
            health_initTaskHealth(g_healthMetrics.uploadTaskHealth, "NetworkTask", networkTaskHandle, kNetworkTaskStackSize);
        }
    }

    BaseType_t serialTaskResult = xTaskCreatePinnedToCore(
        serialTask,
        "SerialTask",
        kSerialTaskStackSize,
        nullptr,
        3,
        &serialTaskHandle,
        0);

    if (serialTaskResult != pdPASS)
    {
        logFatalf("[Startup] Failed to create serial task");
    }
    else
    {
        esp_task_wdt_add(serialTaskHandle);
        health_initTaskHealth(g_healthMetrics.serialTaskHealth, "SerialTask", serialTaskHandle, kSerialTaskStackSize);
    }

    // SD settings can also change before WiFi provisioning.
    {
        logDebugf("[Startup] Starting Maintenance Task...");
        BaseType_t maintenanceTaskResult = xTaskCreatePinnedToCore(
            maintenanceTask,
            "MaintenanceTask",
            8192,
            nullptr,
            1,
            &maintenanceTaskHandle,
            0);

        if (maintenanceTaskResult != pdPASS)
        {
            logFatalf("[Startup] Failed to create maintenance task");
        }
        else
        {
            // Do not register MaintenanceTask with the task WDT: it frequently blocks on the SD
            // mutex while WebServer (recordings, etc.) scans or streams files; a blocked task
            // cannot call esp_task_wdt_reset() and would abort the whole system after the timeout.
            health_initTaskHealth(g_healthMetrics.maintenanceTaskHealth, "MaintenanceTask", maintenanceTaskHandle, 8192);
        }
    }

    // Start Web Server Task (needed for both AP mode and normal mode)
    // Pin to core 1 so HTTP/SD work does not preempt MaintenanceTask (prio 1) on core 0.
    logDebugf("[Startup] Starting Web Server Task...");
    BaseType_t webServerTaskResult = xTaskCreatePinnedToCore(
        webServerTask,
        "WebServer",
        8192,
        nullptr,
        2,  // Priority 2 (same as RecordTask/NetworkTask, higher than MaintenanceTask)
        &webServerTaskHandle,
        1);  // Core 1 (keep Maintenance/Upload/Serial on core 0)

    if (webServerTaskResult != pdPASS)
    {
        logFatalf("[Startup] Failed to create web server task");
    }
    else
    {
        // Do not register WebServer with the task WDT: handleClient() and SD-backed handlers can block
        // for extended periods (same class of issue as MaintenanceTask — mutex / slow I/O); a blocked task
        // cannot call esp_task_wdt_reset() and would abort the whole system.
        health_initTaskHealth(g_healthMetrics.webServerTaskHealth, "WebServer", webServerTaskHandle, 8192);
    }

    // Report local readiness before waiting for a saved Wi-Fi network.
    {
        const bool storageOk = ensureStorage();
        const bool sdReady = storageOk && isStorageModeSdCard();
        StaticJsonDocument<384> readyDoc;
        readyDoc["ty"] = "ready";
        readyDoc["tm"] = getFormattedUtcTime();
        readyDoc["ms"] = "Device setup complete";
        readyDoc["mc"] = getDeviceId();
        readyDoc["si"] = getSessionId();
        readyDoc["dv"] = true;
        readyDoc["nw"] = WiFi.isConnected();
        readyDoc["ip"] = WiFi.isConnected() ? WiFi.localIP().toString() : "";
        readyDoc["ba"] = false;  // Not verified until first successful request
        readyDoc["ti"] = timeKeeper().timeIsValid();
        readyDoc["re"] = (recordTaskHandle != nullptr);
        readyDoc["sd"] = sdReady;
        String readyOutput;
        serializeJson(readyDoc, readyOutput);
        serialWriteJsonAtomic(readyOutput);
    }

#if defined(ECHO)
    echoLed_notifyDeviceReady();
#endif

    if (hasWiFiCredentials && network_hasAnyWiFiCredentials())
    {
        connectToWiFi();
    }
}

bool system_isUploading()
{
    return networkHandler_isUploading();
}

int system_getUploadQueueSize()
{
    // PSRAM mode: PSRAM queue count; SD mode: names remaining in per-day upload_list files
    if (isStorageModePsram()) {
        return static_cast<int>(psramQueue_getPendingCount());
    }
    return static_cast<int>(uploadQueue_getPendingCount());
}


void system_notifySettingsChanged()
{
    g_lastSettingsChangeMs = millis();
    g_pendingConfigMessage = true;
}

void system_clearPendingConfigMessage()
{
    g_pendingConfigMessage = false;
    g_lastSettingsChangeMs = 0;
}

// Check if WiFi credentials were just added and start tasks if needed
void system_checkAndStartTasksIfWiFiConfigured()
{
    if (system_rebootPending()) return;
    static bool lastWiFiState = false;
    static bool initialized = false;
    bool currentWiFiState = network_hasAnyWiFiCredentials();
    
    // Initialize on first call (during setup)
    if (!initialized)
    {
        lastWiFiState = currentWiFiState;
        initialized = true;
        return;  // Don't trigger on first call, just initialize
    }
    
    // If WiFi credentials were just added (transition from false to true)
    if (!lastWiFiState && currentWiFiState)
    {
        logInfof("[System] WiFi credentials detected - starting tasks");

        if (networkTaskHandle == nullptr)
        {
            logInfof("[System] Starting NetworkTask");
            networkHandler_init();
            if (networkTaskHandle != nullptr)
            {
                health_initTaskHealth(g_healthMetrics.uploadTaskHealth, "NetworkTask", networkTaskHandle, kNetworkTaskStackSize);
            }
        }
        
        // Start Maintenance Task if it doesn't exist
        if (maintenanceTaskHandle == nullptr)
        {
            logInfof("[System] Starting Maintenance Task");
            BaseType_t maintenanceTaskResult = xTaskCreatePinnedToCore(
                maintenanceTask,
                "MaintenanceTask",
                8192,
                nullptr,
                1,
                &maintenanceTaskHandle,
                0);
            
            if (maintenanceTaskResult != pdPASS)
            {
                logErrorf("[System] Failed to create maintenance task");
            }
            else
            {
                // See startup path: MaintenanceTask is not on the task WDT (SD mutex vs WebServer).
                health_initTaskHealth(g_healthMetrics.maintenanceTaskHealth, "MaintenanceTask", maintenanceTaskHandle, 8192);
            }
        }
        
        // Reinitialize network to start WiFi connection
        // BUT: If we're in AP mode, don't call network_begin() yet - it will switch WiFi mode
        // and kill the AP connection. The device will reboot anyway, so let it happen on next boot.
        if (!boondock_server_isAPModeActive())
        {
            network_begin();
        }
        else
        {
            logInfof("[System] WiFi credentials saved in AP mode - will connect after reboot");
        }
    }
    else if (lastWiFiState && !currentWiFiState)
    {
        // RecordTask closes its own active clip before entering AP idle.
        logInfof("[System] WiFi credentials removed - tasks will idle");
    }
    
    lastWiFiState = currentWiFiState;
}

void loop()
{
    // Starting the network Loop
    network_loop();
    
    static unsigned long lastRssiUpdateMs = 0;
    constexpr unsigned long kRssiUpdateIntervalMs = 5000;
    unsigned long currentTimeMs = millis();
    if (currentTimeMs - lastRssiUpdateMs >= kRssiUpdateIntervalMs)
    {
        network_updateRssi();
        lastRssiUpdateMs = currentTimeMs;
    }

    logger_tick();
    timeKeeper().loop();

    static unsigned long lastMemoryCheckMs = 0;
    const unsigned long kMemoryCheckIntervalMs = MEMORY_MONITOR_INTERVAL_MS;
    if (lastMemoryCheckMs == 0 || (currentTimeMs - lastMemoryCheckMs >= kMemoryCheckIntervalMs))
    {
        checkMemorySafety();
        lastMemoryCheckMs = currentTimeMs;
    }
    
    // Feed watchdog for loop() task
    esp_task_wdt_reset();

    vTaskDelay(pdMS_TO_TICKS(10));
}

SystemHealthMetrics system_getHealthMetrics()
{
    return health_getHealthMetrics();
}

void system_resetMetrics()
{
    health_resetMetrics();
}

TaskHealthMetrics system_getTaskHealthMetrics(const char* taskName)
{
    return health_getTaskHealthMetrics(taskName);
}
