#pragma once

#include <stddef.h>
#include <stdint.h>

namespace dashboard_ws {
enum class Page : uint8_t { Audio, LiveAudio };

bool start();
void stop();
bool hasSubscribers(Page page);
bool takeActivity();
// Copies a frame into a bounded pending slot; drops it if the slot is busy.
void publish(Page page, const uint8_t* data, size_t length);
}
