package com.linkmonitor.kafka.consumer.handler;

/**
 * Backwards-compatibility shim. The UCC logic has been moved to {@link UccHandler}.
 * This package-private class exists only to avoid breaking external code that may
 * still reference UccIndHandler. New code should use UccHandler directly.
 */
class UccIndHandler extends UccHandler {
    // Intentionally empty. All logic delegated to UccHandler.
}
