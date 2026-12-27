#include "config.h"
#include "logger.h"
#include "wifi_tx_diagnostics.h"

#include <atomic>
#include <cstdint>
#include <esp_heap_caps.h>
#include <esp_private/wifi.h>
#include <esp_wifi.h>
#include <lwip/opt.h>

namespace
{
    // Counters cover the existing station TX wrapper only, not every driver
    // allocation or over-the-air retransmission. No logs, locks or allocation
    // in the transmit callback. Keep cumulative counters across Wi-Fi restarts.
    std::atomic<uint32_t> txCalls{0};
    std::atomic<uint32_t> txErrors{0};
    std::atomic<uint32_t> txNoMem{0};
    std::atomic<int32_t> txLastError{0};

    void countStationTx(esp_err_t result)
    {
        txCalls.fetch_add(1, std::memory_order_relaxed);
        if (result == ESP_OK) return;
        txLastError.store(result, std::memory_order_relaxed);
        if (result == ESP_ERR_NO_MEM
#ifdef ESP_ERR_WIFI_NO_MEM
            || result == ESP_ERR_WIFI_NO_MEM
#endif
        )
            txNoMem.fetch_add(1, std::memory_order_relaxed);
        txErrors.fetch_add(1, std::memory_order_relaxed);
    }
}

WifiTxDiagnostics wifi_tx_diagnostics_snapshot()
{
    return {txCalls.load(std::memory_order_relaxed), txErrors.load(std::memory_order_relaxed),
            txNoMem.load(std::memory_order_relaxed), txLastError.load(std::memory_order_relaxed)};
}

extern "C" esp_err_t __real_esp_wifi_init(const wifi_init_config_t *config);
extern "C" esp_err_t __real_esp_wifi_internal_tx_by_ref(wifi_interface_t iface, void *buffer,
                                                       size_t length, void *pbuf);

extern "C" esp_err_t __wrap_esp_wifi_init(const wifi_init_config_t *config)
{
    // Arduino overrides the ESP32 SDK's static TX pool with heap allocations.
    // Restore just the SDK's TX pool and keep Arduino's RX and cache sizing.
    wifi_init_config_t reservedConfig = *config;
    static_assert(WIFI_STATIC_TX_BUFFER_NUM > 0, "This ESP32 build needs the SDK static Wi-Fi TX pool");
    reservedConfig.tx_buf_type = 0; // Static TX buffers in wifi_init_config_t.
    reservedConfig.static_tx_buf_num = WIFI_STATIC_TX_BUFFER_NUM;
    reservedConfig.dynamic_tx_buf_num = 0;
    const size_t dmaBefore = heap_caps_get_free_size(MALLOC_CAP_DMA);
    const size_t blockBefore = heap_caps_get_largest_free_block(MALLOC_CAP_DMA);
    const esp_err_t result = __real_esp_wifi_init(&reservedConfig);
    const size_t dmaAfter = heap_caps_get_free_size(MALLOC_CAP_DMA);
    const size_t blockAfter = heap_caps_get_largest_free_block(MALLOC_CAP_DMA);
    if (result != ESP_OK)
    {
        logLocalWarnf("[WiFi] Static TX pool init failed buffers=%d esp_err=%d",
                      reservedConfig.static_tx_buf_num, result);
    }
    // Configuration passed to the actual SDK init, not just defaults. Capture
    // heap values before logging so formatting cannot affect this sample.
    auto log = result == ESP_OK ? logFileInfof : logLocalWarnf;
    log("[WiFiBuffers] tx_type=%d static_tx=%d dynamic_tx=%d cache_tx=%d static_rx=%d dynamic_rx=%d copy_sta_tx=%d init_result=%d dma_before=%zu dma_after=%zu dma_block_before=%zu dma_block_after=%zu",
        reservedConfig.tx_buf_type, reservedConfig.static_tx_buf_num, reservedConfig.dynamic_tx_buf_num,
        reservedConfig.cache_tx_buf_num, reservedConfig.static_rx_buf_num, reservedConfig.dynamic_rx_buf_num,
        WIFI_STA_USE_COPY_TX, result, dmaBefore, dmaAfter, blockBefore, blockAfter);
    log("[LwIPConfig] tcp_mss=%lu tcp_snd_buf=%lu tcp_snd_queuelen=%lu tcp_wnd=%lu tcp_seg_pool=%lu pbuf_pool=%lu mem_libc_malloc=%d memp_malloc=%d lwip_stats=%d",
        static_cast<unsigned long>(TCP_MSS), static_cast<unsigned long>(TCP_SND_BUF),
        static_cast<unsigned long>(TCP_SND_QUEUELEN), static_cast<unsigned long>(TCP_WND),
        static_cast<unsigned long>(MEMP_NUM_TCP_SEG), static_cast<unsigned long>(PBUF_POOL_SIZE),
        MEM_LIBC_MALLOC, MEMP_MEM_MALLOC,
#if LWIP_STATS
        1);
#else
        0);
#endif
    return result;
}

extern "C" esp_err_t __wrap_esp_wifi_internal_tx_by_ref(wifi_interface_t iface, void *buffer,
                                                       size_t length, void *pbuf)
{
    if (iface != WIFI_IF_STA)
    {
        return __real_esp_wifi_internal_tx_by_ref(iface, buffer, length, pbuf);
    }
#if WIFI_STA_USE_COPY_TX
    if (length > UINT16_MAX)
    {
        countStationTx(ESP_ERR_INVALID_ARG);
        return ESP_ERR_INVALID_ARG;
    }
    // The copy API does not retain the lwIP pbuf while the frame is queued.
    const esp_err_t result = esp_wifi_internal_tx(iface, buffer, static_cast<uint16_t>(length));
#else
    const esp_err_t result = __real_esp_wifi_internal_tx_by_ref(iface, buffer, length, pbuf);
#endif
    countStationTx(result);
    return result;
}
