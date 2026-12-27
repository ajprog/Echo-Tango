#include "dashboard_http.h"
#include <lwip/sockets.h>
#include <esp_heap_caps.h>
#include <esp_task_wdt.h>
#include <esp_ota_ops.h>
#include <cerrno>
#include <cstring>
#include "logger.h"

namespace {
constexpr size_t kMaxBody = 16 * 1024; // includes enterprise Wi-Fi PEM/config import
constexpr size_t kMaxQuery = 2048;
constexpr size_t kMaxMultipartHeader = 1024;
constexpr size_t kMaxBoundary = 70;
constexpr size_t kIoChunk = 1024;

const char* statusText(int code) {
    switch (code) {
        case 200: return "OK"; case 204: return "No Content";
        case 206: return "Partial Content"; case 400: return "Bad Request";
        case 401: return "Unauthorized"; case 403: return "Forbidden";
        case 404: return "Not Found"; case 405: return "Method Not Allowed";
        case 409: return "Conflict"; case 413: return "Payload Too Large";
        case 415: return "Unsupported Media Type"; case 416: return "Range Not Satisfiable";
        case 422: return "Unprocessable Entity"; case 500: return "Internal Server Error";
        case 503: return "Service Unavailable"; case 504: return "Gateway Timeout";
        default: return "Response";
    }
}
int hexDigit(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}
// Read exactly n body bytes without treating a short TCP read as EOF.
bool receive(httpd_req_t* req, uint8_t* out, size_t n) {
    const unsigned long start = millis();
    while (n) {
        if (millis() - start >= 5000) return false;
        const int r = httpd_req_recv(req, reinterpret_cast<char*>(out), n);
        if (r == HTTPD_SOCK_ERR_TIMEOUT) continue;
        if (r <= 0) return false;
        out += r; n -= static_cast<size_t>(r);
        if (esp_task_wdt_status(nullptr) == ESP_OK) esp_task_wdt_reset();
    }
    return true;
}
}

void DashboardWebServer::on(const char* path, httpd_method_t method, Handler handler, Handler upload) {
    routes_.push_back({path, method, handler, upload});
}
void DashboardWebServer::begin() {
    if (handle_) return;
    httpd_config_t cfg = HTTPD_DEFAULT_CONFIG();
    cfg.server_port = port_;
    cfg.ctrl_port = 32769; // port 81 native WebSocket listener uses the default 32768
    cfg.core_id = 1; // retain the original HTTP task affinity
    cfg.task_priority = 2;
    cfg.stack_size = 8192; // existing handlers include settings and SD operations
    cfg.max_open_sockets = 3;
    cfg.max_uri_handlers = 3;
    cfg.max_resp_headers = 8;
    cfg.lru_purge_enable = true;
    cfg.recv_wait_timeout = 2;
    cfg.send_wait_timeout = 2;
    cfg.uri_match_fn = httpd_uri_match_wildcard;
    if (httpd_start(&handle_, &cfg) != ESP_OK) { handle_ = nullptr; return; }
    for (auto method : {HTTP_GET, HTTP_POST, HTTP_DELETE}) {
        httpd_uri_t uri{};
        uri.uri = "/*";
        uri.method = method;
        uri.handler = dispatch;
        uri.user_ctx = this;
        if (httpd_register_uri_handler(handle_, &uri) != ESP_OK) { stop(); return; }
    }
}
bool DashboardWebServer::stop() {
    if (handle_) {
        // HTTPD stop waits for the current handler and frees its sessions.
        if (httpd_stop(handle_) == ESP_OK) handle_ = nullptr;
        else { logLocalWarnf("[HTTP] Native server stop failed"); return false; }
    }
    return true;
}
String DashboardWebServer::urlDecode(const String& value) {
    String out;
    if (!out.reserve(value.length())) return out;
    for (size_t i = 0; i < value.length(); ++i) {
        char c = value[i];
        if (c == '+') c = ' ';
        else if (c == '%' && i + 2 < value.length()) {
            const int a = hexDigit(value[i+1]), b = hexDigit(value[i+2]);
            if (a >= 0 && b >= 0) {
                c = static_cast<char>((a << 4) | b);
                // Never introduce a hidden C-string terminator into a path/argument.
                if (!c) return String();
                i += 2;
            }
        }
        out += c;
    }
    return out;
}
bool DashboardWebServer::findArg(const String& encoded, const char* name, String* result) {
    size_t start = 0;
    while (start < encoded.length()) {
        int end = encoded.indexOf('&', start);
        if (end < 0) end = encoded.length();
        int eq = encoded.indexOf('=', start);
        if (eq < 0 || eq > end) eq = end;
        if (urlDecode(encoded.substring(start, eq)) == name) {
            if (result) *result = urlDecode(encoded.substring(eq < end ? eq+1 : eq, end));
            return true;
        }
        start = end + 1;
    }
    return false;
}
bool DashboardWebServer::hasArg(const char* name) const {
    return (!strcmp(name, "plain") && body_.length()) || findArg(query_, name, nullptr) || findArg(form_, name, nullptr);
}
String DashboardWebServer::arg(const char* name) const {
    if (!strcmp(name, "plain") && body_.length()) return body_;
    String value;
    if (!findArg(query_, name, &value)) findArg(form_, name, &value);
    return value;
}
bool DashboardWebServer::hasHeader(const char* name) const { return httpd_req_get_hdr_value_len(req_, name) > 0; }
String DashboardWebServer::header(const char* name) const {
    const size_t n = httpd_req_get_hdr_value_len(req_, name);
    if (!n || n > 1024) return String();
    char buf[1025];
    if (httpd_req_get_hdr_value_str(req_, name, buf, n + 1) != ESP_OK) return String();
    return String(buf);
}
void DashboardWebServer::sendHeader(const char* name, const String& value) {
    // Response header names are static route constants. Reject CR/LF in dynamic values.
    if (responded_ || value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) return;
    headers_.push_back({name, value});
}
void DashboardWebServer::send(int code, const char* type, const String& body) {
    if (responded_) { failed_ = true; return; }
    responded_ = true;
    char status[64];
    snprintf(status, sizeof(status), "%d %s", code, statusText(code));
    if (contentLength_ == SIZE_MAX) {
        if (httpd_resp_set_status(req_, status) != ESP_OK || httpd_resp_set_type(req_, type) != ESP_OK) { failed_ = true; return; }
        for (const auto& h : headers_) if (httpd_resp_set_hdr(req_, h.name, h.value.c_str()) != ESP_OK) { failed_ = true; return; }
        failed_ = httpd_resp_send(req_, body.c_str(), body.length()) != ESP_OK;
        return;
    }
    // HTTPD's chunked API cannot retain Content-Length for WAV seeking.
    // Send a fixed-length response and close the connection at handler exit.
    streaming_ = true;
    remaining_ = contentLength_;
    String head = String("HTTP/1.1 ") + status + "\r\nContent-Type: " + type +
                  "\r\nContent-Length: " + String(static_cast<unsigned long>(remaining_)) + "\r\nConnection: close\r\n";
    for (const auto& h : headers_) { head += h.name; head += ": "; head += h.value; head += "\r\n"; }
    head += "\r\n";
    if (!sendRaw(head.c_str(), head.length())) return;
    if (body.length()) sendContent(body.c_str(), body.length());
}
bool DashboardWebServer::sendRaw(const char* data, size_t length, bool paced) {
    const int fd = httpd_req_to_sockfd(req_);
    const unsigned long start = millis();
    unsigned long progress = start;
    while (length && !failed_) {
        if (millis() - start >= 10000 || millis() - progress >= 3000) { failed_ = true; break; }
        const int n = lwip_send(fd, data, std::min(length, size_t(2048)), MSG_DONTWAIT);
        if (n > 0) {
            data += n; length -= n; progress = millis();
            if (paced && length) delay(20);
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOMEM || errno == ENOBUFS || errno == EINTR)) delay(20);
        else failed_ = true;
    }
    return !failed_;
}
void DashboardWebServer::sendContent(const char* data, size_t length) {
    if (!streaming_ || length > remaining_) { failed_ = true; return; }
    if (sendRaw(data, length)) remaining_ -= length;
}
void DashboardWebServer::sendAsset(const char* type, const char* data, size_t length) {
    setContentLength(length);
    send(200, type);
    if (!failed_ && sendRaw(data, length, true)) remaining_ = 0;
    if (failed_) logLocalWarnf("[Dashboard] Incomplete %s dma_free=%u dma_largest=%u", req_->uri,
        static_cast<unsigned>(heap_caps_get_free_size(MALLOC_CAP_DMA)),
        static_cast<unsigned>(heap_caps_get_largest_free_block(MALLOC_CAP_DMA)));
}
bool DashboardWebServer::readBody() {
    if (!req_->content_len) return true;
    if (req_->content_len > kMaxBody) { send(413, "text/plain", "Request too large"); return false; }
    String* target = &body_;
    if (header("Content-Type").startsWith("application/x-www-form-urlencoded")) target = &form_;
    if (!target->reserve(req_->content_len)) { send(503, "text/plain", "Insufficient memory"); return false; }
    uint8_t buf[512];
    size_t left = req_->content_len;
    while (left) {
        const size_t n = std::min(left, sizeof(buf));
        if (!receive(req_, buf, n) || memchr(buf, 0, n) || !target->concat(reinterpret_cast<const char*>(buf), n)) return false;
        left -= n;
    }
    return true;
}
bool DashboardWebServer::readMultipart(Handler callback) {
    const String type = header("Content-Type");
    const int bpos = type.indexOf("boundary=");
    if (!type.startsWith("multipart/form-data") || bpos < 0) return false;
    String boundary = type.substring(bpos + 9); boundary.trim();
    if (boundary.startsWith("\"") && boundary.endsWith("\"")) boundary = boundary.substring(1, boundary.length()-1);
    if (!boundary.length() || boundary.length() > kMaxBoundary || boundary.indexOf('\r') >= 0 || boundary.indexOf('\n') >= 0) return false;
    const auto* part = esp_ota_get_next_update_partition(nullptr);
    if (!part || req_->content_len > part->size + 2048) return false;
    size_t left = req_->content_len;
    String preamble;
    if (!preamble.reserve(kMaxMultipartHeader)) return false;
    const unsigned long start = millis();
    while (left && preamble.length() < kMaxMultipartHeader && !preamble.endsWith("\r\n\r\n")) {
        uint8_t c;
        if (millis() - start >= 5000 || !receive(req_, &c, 1) || !c || !preamble.concat(static_cast<char>(c))) return false;
        --left;
    }
    if (!preamble.startsWith("--" + boundary + "\r\n") || !preamble.endsWith("\r\n\r\n") || preamble.indexOf("name=\"firmware\"") < 0) return false;
    const int filename = preamble.indexOf("filename=\"");
    const int nameEnd = filename < 0 ? -1 : preamble.indexOf('"', filename + 10);
    if (nameEnd <= filename + 10) return false;
    upload_.filename = preamble.substring(filename + 10, nameEnd);
    if (!upload_.filename.endsWith(".bin")) return false;
    const String tail = "\r\n--" + boundary + "--\r\n";
    if (left <= tail.length() || left - tail.length() > part->size) return false;
    // Browser FormData sends one firmware field and the final CRLF. Withhold
    // the closing boundary, and finalize only after it is received and checked.
    size_t payload = left - tail.length();
    const String delimiter = "\r\n--" + boundary;
    size_t matched = 0;
    upload_.status = UPLOAD_FILE_START; callback();
    uint8_t buf[kIoChunk];
    while (payload) {
        const size_t n = std::min(payload, sizeof(buf));
        if (!receive(req_, buf, n)) goto abort;
        for (size_t i = 0; i < n; ++i) {
            // The boundary cannot contain CR/LF, so CR is its only possible prefix.
            if (buf[i] == static_cast<uint8_t>(delimiter[matched])) {
                if (++matched == delimiter.length()) goto abort; // unexpected extra part
            } else matched = buf[i] == '\r' ? 1 : 0;
        }
        upload_.status = UPLOAD_FILE_WRITE;
        upload_.buf = buf; upload_.currentSize = n; upload_.totalSize += n;
        callback(); payload -= n;
        delay(1);
    }
    if (!receive(req_, buf, tail.length()) || memcmp(buf, tail.c_str(), tail.length())) goto abort;
    upload_.status = UPLOAD_FILE_END; upload_.buf = nullptr; upload_.currentSize = 0; callback();
    return true;
abort:
    upload_.status = UPLOAD_FILE_ABORTED; upload_.buf = nullptr; upload_.currentSize = 0; callback();
    return false;
}
esp_err_t DashboardWebServer::dispatch(httpd_req_t* req) { return static_cast<DashboardWebServer*>(req->user_ctx)->handle(req); }
esp_err_t DashboardWebServer::handle(httpd_req_t* req) {
    busy_.store(true);
    req_ = req;
    responded_ = streaming_ = failed_ = false; remaining_ = 0; contentLength_ = SIZE_MAX;
    headers_.clear(); query_ = form_ = body_ = String(); upload_ = FirmwareUpload{};
    const bool allowed = [&]() {
        if (!apOnly_) return true;
        sockaddr_in addr{}; socklen_t len = sizeof(addr);
        return getsockname(httpd_req_to_sockfd(req), reinterpret_cast<sockaddr*>(&addr), &len) == 0 &&
               addr.sin_family == AF_INET && addr.sin_addr.s_addr == static_cast<uint32_t>(apIp_);
    }();
    if (!allowed) send(403, "text/plain", "AP interface only");
    else {
        const char* end = strchr(req->uri, '?');
        const size_t pathLen = end ? static_cast<size_t>(end - req->uri) : strlen(req->uri);
        const size_t qlen = httpd_req_get_url_query_len(req);
        if (qlen > kMaxQuery) { send(413, "text/plain", "Query too large"); failed_ = true; }
        else {
            if (end) query_ = end + 1;
            const Route* route = nullptr;
            for (const auto& r : routes_) if (r.method == req->method && strlen(r.path) == pathLen && !memcmp(r.path, req->uri, pathLen)) { route = &r; break; }
            if (route) {
                const bool ok = route->upload ? readMultipart(route->upload) : readBody();
                if (ok) route->handler();
                else if (!responded_) send(400, "text/plain", "Invalid or incomplete request");
                if (!ok) failed_ = true; // close instead of reusing a partially consumed connection
            } else {
                if (notFound_) notFound_();
                else send(404, "text/plain", "Not Found");
                if (req->content_len) failed_ = true;
            }
        }
    }
    if (!responded_) send(500, "text/plain", "No response");
    // Raw fixed-length responses use Connection: close; HTTPD closes on ESP_FAIL.
    const bool close = streaming_ || failed_ || !allowed;
    if (streaming_ && remaining_) logLocalWarnf("[HTTP] Incomplete response: %u bytes remaining", static_cast<unsigned>(remaining_));
    // Release large request strings after each request, not just on shutdown.
    query_ = String(); form_ = String(); body_ = String(); upload_ = FirmwareUpload{};
    headers_.clear(); req_ = nullptr;
    busy_.store(false);
    return close ? ESP_FAIL : ESP_OK;
}
