#pragma once

#include <cstdint>

// Cumulative counters of calls to the existing station TX wrapper.
// Individual fields are atomic snapshots; deltas cover all station traffic
// in the measurement window, not exclusively the upload's TCP connection.
struct WifiTxDiagnostics
{
    uint32_t calls;
    uint32_t errors;
    uint32_t noMem;
    int32_t lastError;
};

WifiTxDiagnostics wifi_tx_diagnostics_snapshot();
