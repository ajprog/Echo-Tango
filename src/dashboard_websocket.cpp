#include "dashboard_websocket.h"

#include <Arduino.h>
#include <ArduinoJson.h>
#include <esp_http_server.h>
#include <freertos/FreeRTOS.h>
#include <freertos/semphr.h>
#include <atomic>
#include <cstring>
#include <cstdlib>
#include "logger.h"

namespace dashboard_ws {
namespace {
constexpr size_t kMaxClients = 4;
constexpr size_t kMaxCommandBytes = 256;
constexpr size_t kMaxFrameBytes = 4096;
constexpr uint8_t kAudio = 1;
constexpr uint8_t kLive = 2;

// Only the HTTPD task accesses per-session subscriptions. Producers read counts.
std::atomic<unsigned> audioSubscribers{0};
std::atomic<unsigned> liveSubscribers{0};
std::atomic<bool> activity{false};
httpd_handle_t server = nullptr;
SemaphoreHandle_t sendMutex = nullptr;

struct Session { uint8_t pages; };
struct Pending {
    Page page;
    httpd_handle_t handle;
    uint8_t* data;
    size_t length;
};
Pending audioPending{Page::Audio, nullptr, nullptr, 0};
Pending livePending{Page::LiveAudio, nullptr, nullptr, 0};

uint8_t mask(Page page) { return page == Page::Audio ? kAudio : kLive; }

void changePages(Session* session, uint8_t pages)
{
    const uint8_t old = session->pages;
    if ((old ^ pages) & kAudio) {
        if (pages & kAudio) ++audioSubscribers;
        else --audioSubscribers;
    }
    if ((old ^ pages) & kLive) {
        if (pages & kLive) ++liveSubscribers;
        else --liveSubscribers;
    }
    session->pages = pages;
}

void freeSession(void* context)
{
    auto* session = static_cast<Session*>(context);
    changePages(session, 0);
    free(session);
}

esp_err_t handleWebSocket(httpd_req_t* req)
{
    if (req->method == HTTP_GET) {
        auto* session = static_cast<Session*>(calloc(1, sizeof(Session)));
        if (!session) return ESP_ERR_NO_MEM;
        req->sess_ctx = session;
        req->free_ctx = freeSession;
        activity.store(true);
        return ESP_OK;
    }

    httpd_ws_frame_t frame{};
    esp_err_t err = httpd_ws_recv_frame(req, &frame, 0);
    if (err != ESP_OK) return err;
    if (frame.len > kMaxCommandBytes) return ESP_FAIL;
    uint8_t payload[kMaxCommandBytes + 1]{};
    frame.payload = payload;
    err = httpd_ws_recv_frame(req, &frame, sizeof(payload) - 1);
    if (err != ESP_OK) return err;
    if (frame.type != HTTPD_WS_TYPE_TEXT || !frame.final) return ESP_OK;

    auto* session = static_cast<Session*>(req->sess_ctx);
    if (!session) return ESP_FAIL;
    StaticJsonDocument<256> doc;
    if (deserializeJson(doc, payload, frame.len)) return ESP_OK;
    const char* action = doc["action"] | "";
    const char* page = doc["page"] | "";
    const uint8_t bit = strcmp(page, "audio") == 0 ? kAudio :
                        strcmp(page, "live-audio") == 0 ? kLive : 0;
    if (!bit) return ESP_OK;
    if (strcmp(action, "subscribe") == 0) {
        changePages(session, session->pages | bit);
        activity.store(true);
    } else if (strcmp(action, "unsubscribe") == 0) {
        changePages(session, session->pages & ~bit);
    }
    return ESP_OK;
}

// Runs on HTTPD's own task, so socket sends and session access are serialized.
// The slot remains occupied until this callback completes (including all sends).
void sendPending(void* arg)
{
    auto* pending = static_cast<Pending*>(arg);
    int clients[kMaxClients];
    size_t count = kMaxClients;
    if (httpd_get_client_list(pending->handle, &count, clients) == ESP_OK) {
        httpd_ws_frame_t frame{};
        frame.final = true;
        frame.type = pending->page == Page::Audio ? HTTPD_WS_TYPE_TEXT : HTTPD_WS_TYPE_BINARY;
        frame.payload = pending->data;
        frame.len = pending->length;
        for (size_t i = 0; i < count; ++i) {
            const int fd = clients[i];
            if (httpd_ws_get_fd_info(pending->handle, fd) != HTTPD_WS_CLIENT_WEBSOCKET) continue;
            auto* session = static_cast<Session*>(httpd_sess_get_ctx(pending->handle, fd));
            if (!session || !(session->pages & mask(pending->page))) continue;
            if (httpd_ws_send_frame_async(pending->handle, fd, &frame) != ESP_OK)
                httpd_sess_trigger_close(pending->handle, fd);
        }
    }
    xSemaphoreTake(sendMutex, portMAX_DELAY);
    free(pending->data);
    pending->data = nullptr;
    pending->length = 0;
    xSemaphoreGive(sendMutex);
}

void clearPending(Pending& pending)
{
    free(pending.data);
    pending.data = nullptr;
    pending.length = 0;
    pending.handle = nullptr;
}
} // namespace

bool start()
{
    // start/stop are called only by the existing web-server management task.
    if (!sendMutex) sendMutex = xSemaphoreCreateMutex();
    if (!sendMutex) return false;
    xSemaphoreTake(sendMutex, portMAX_DELAY);
    const bool alreadyRunning = server != nullptr;
    xSemaphoreGive(sendMutex);
    if (alreadyRunning) return true;
    httpd_config_t config = HTTPD_DEFAULT_CONFIG();
    config.server_port = 81;
    config.max_open_sockets = kMaxClients;
    config.max_uri_handlers = 1;
    config.lru_purge_enable = true;
    config.send_wait_timeout = 1;
    config.recv_wait_timeout = 1;
    config.core_id = 0;
    httpd_handle_t handle = nullptr;
    if (httpd_start(&handle, &config) != ESP_OK) return false;
    httpd_uri_t uri{};
    uri.uri = "/ws";
    uri.method = HTTP_GET;
    uri.handler = handleWebSocket;
    uri.is_websocket = true;
    if (httpd_register_uri_handler(handle, &uri) != ESP_OK) {
        httpd_stop(handle);
        return false;
    }
    xSemaphoreTake(sendMutex, portMAX_DELAY);
    server = handle;
    xSemaphoreGive(sendMutex);
    return true;
}

void stop()
{
    if (!sendMutex) return;
    xSemaphoreTake(sendMutex, portMAX_DELAY);
    httpd_handle_t handle = server;
    server = nullptr; // Block producers before stopping; never hold the mutex during stop.
    xSemaphoreGive(sendMutex);
    if (!handle) return;
    const esp_err_t err = httpd_stop(handle);
    if (err != ESP_OK) {
        // Do not free buffers a surviving HTTPD task might still be using.
        logErrorf("[WebSocket] Native server stop failed: %d", static_cast<int>(err));
        xSemaphoreTake(sendMutex, portMAX_DELAY);
        server = handle;
        xSemaphoreGive(sendMutex);
        return;
    }
    xSemaphoreTake(sendMutex, portMAX_DELAY);
    // Work left in the control queue may not execute during shutdown.
    clearPending(audioPending);
    clearPending(livePending);
    xSemaphoreGive(sendMutex);
    audioSubscribers.store(0);
    liveSubscribers.store(0);
    activity.store(false);
}

bool hasSubscribers(Page page)
{
    return (page == Page::Audio ? audioSubscribers.load() : liveSubscribers.load()) != 0;
}

bool takeActivity() { return activity.exchange(false); }

void publish(Page page, const uint8_t* data, size_t length)
{
    if (!sendMutex || !data || !length || length > kMaxFrameBytes || !hasSubscribers(page)) return;
    if (xSemaphoreTake(sendMutex, 0) != pdTRUE) return;
    Pending& pending = page == Page::Audio ? audioPending : livePending;
    if (server && !pending.data) {
        pending.data = static_cast<uint8_t*>(malloc(length));
        if (pending.data) {
            memcpy(pending.data, data, length);
            pending.handle = server;
            pending.length = length;
            if (httpd_queue_work(server, sendPending, &pending) != ESP_OK)
                clearPending(pending);
        }
    }
    xSemaphoreGive(sendMutex);
}
} // namespace dashboard_ws
