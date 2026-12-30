#pragma once
#include <atomic>
#include <stdint.h>
#include <stddef.h>
#include <string.h>

// Exactly one producer and one consumer. Storage is allocated once at startup.
// Power-of-two capacity keeps slot indexing correct across uint32_t rollover.
template<size_t N> class PcmPipe {
public:
    static size_t prefix(size_t stored, size_t limit, size_t frames) {
        if (stored >= limit) return 0;
        return frames < limit - stored ? frames : limit - stored;
    }
    static uint32_t elapsed(uint32_t start, uint32_t last, uint32_t now, bool buffered) {
        return (buffered ? last : now) - start;
    }
    struct Stamp {
        uint32_t first, endMs, gapMs, readMs, epoch, faults;
        uint32_t count;
        bool muted;
    };
    struct Block { Stamp stamp; int16_t data[N]; };
    bool init(Block *p, uint32_t n, uint32_t initial = 0) {
        if (!p || !n || (n & (n-1))) return false;
        slots = p;
        capacity = n;
        head.store(initial);
        tail.store(initial);
        return true;
    }
    uint32_t depth() const {
        const uint32_t r = tail.load(std::memory_order_acquire);
        return head.load(std::memory_order_acquire) - r;
    }
    Block *reserve() {
        const uint32_t h = head.load(std::memory_order_relaxed);
        if (h - tail.load(std::memory_order_acquire) >= capacity) return nullptr;
        return &slots[h & (capacity - 1)];
    }
    void publish() {
        head.store(head.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    }
    bool pop(Stamp &stamp, int16_t *out) {
        const uint32_t r = tail.load(std::memory_order_relaxed);
        if (r == head.load(std::memory_order_acquire)) return false;
        const Block &b = slots[r & (capacity - 1)];
        stamp = b.stamp;
        memcpy(out, b.data, stamp.count * sizeof(int16_t));
        tail.store(r + 1, std::memory_order_release);
        return true;
    }
    void discard() { tail.store(head.load(std::memory_order_acquire), std::memory_order_release); }
private:
    Block *slots = nullptr;
    uint32_t capacity = 0;
    std::atomic<uint32_t> head{0}, tail{0};
};
