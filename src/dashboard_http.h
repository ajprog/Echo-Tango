#pragma once

#include <Arduino.h>
#include <esp_http_server.h>
#include <atomic>
#include <vector>
#include <algorithm>

// Existing upload callbacks receive bounded firmware chunks, never a whole image.
enum FirmwareUploadStatus { UPLOAD_FILE_START, UPLOAD_FILE_WRITE, UPLOAD_FILE_END, UPLOAD_FILE_ABORTED };
struct FirmwareUpload {
    FirmwareUploadStatus status = UPLOAD_FILE_ABORTED;
    String filename;
    uint8_t* buf = nullptr;
    size_t currentSize = 0;
    size_t totalSize = 0;
};

// Native HTTPD request adapter for the existing synchronous device handlers.
// One HTTPD worker owns request state. The management task owns start/stop.
class DashboardWebServer final {
public:
    using Handler = void (*)();
    explicit DashboardWebServer(uint16_t port) : port_(port) {}
    DashboardWebServer(IPAddress ip, uint16_t port) : port_(port), apOnly_(true), apIp_(ip) {}
    ~DashboardWebServer() { stop(); }
    void on(const char* path, httpd_method_t method, Handler handler, Handler upload = nullptr);
    void onNotFound(Handler handler) { notFound_ = handler; }
    void begin();
    bool stop();
    bool isListening() const { return handle_ != nullptr; }
    bool busy() const { return busy_.load(); }
    int method() const { return req_->method; }
    bool hasArg(const char* name) const;
    String arg(const char* name) const;
    bool hasHeader(const char* name) const;
    String header(const char* name) const;
    void sendHeader(const char* name, const String& value);
    void send(int code, const char* type = "text/plain", const String& body = String());
    void setContentLength(size_t length) { contentLength_ = length; }
    void sendContent(const char* data, size_t length);
    bool responseOk() const { return !failed_; }
    void sendAsset(const char* type, const char* data, size_t length);
    FirmwareUpload& upload() { return upload_; }
    static String urlDecode(const String& value);
    template <typename File> size_t streamFile(File& file, const char* type) {
        const size_t length = file.size();
        setContentLength(length);
        send(200, type);
        uint8_t buf[1024];
        size_t sent = 0;
        while (sent < length && responseOk()) {
            const size_t n = file.read(buf, std::min(sizeof(buf), length - sent));
            if (!n) break;
            sendContent(reinterpret_cast<const char*>(buf), n);
            if (!responseOk()) break;
            sent += n;
            delay(1);
        }
        return sent;
    }
private:
    struct Route { const char* path; httpd_method_t method; Handler handler; Handler upload; };
    struct Header { const char* name; String value; };
    uint16_t port_;
    bool apOnly_ = false;
    IPAddress apIp_;
    httpd_handle_t handle_ = nullptr;
    std::atomic<bool> busy_{false};
    std::vector<Route> routes_;
    Handler notFound_ = nullptr;
    httpd_req_t* req_ = nullptr;
    String query_, form_, body_;
    std::vector<Header> headers_;
    FirmwareUpload upload_;
    size_t contentLength_ = SIZE_MAX, remaining_ = 0;
    bool responded_ = false, streaming_ = false, failed_ = false;
    static esp_err_t dispatch(httpd_req_t* req);
    esp_err_t handle(httpd_req_t* req);
    bool readBody();
    bool readMultipart(Handler callback);
    bool sendRaw(const char* data, size_t length, bool paced = false);
    static bool findArg(const String& encoded, const char* name, String* result);
};
