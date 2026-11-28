#include <stdio.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/stream_buffer.h"
#include "esp_random.h"
#include "esp_timer.h"

/* ---------- Config ---------- */
#define PRODUCE_MS     500          // Task 1 period
#define CONSUME_MS     1000         // Task 2 period
#define SB_SIZE        64           // stream buffer bytes
#define SB_TRIGGER     1            // wake the reader on 1 byte (Task 2 polls with timeout 0 anyway)
#define PRIO_PRODUCER  3
#define PRIO_CONSUMER  4

// Why 64 bytes: Task 1 adds at most 2 frames x 17 B = 34 B per second, so 64 B holds the
// worst case of one full second plus a late read, and is ~4x the largest frame.

/* ---------- Frame format ---------- */
// MASK byte: bit0 pressure, bit1 noise, bit2 UV, bit3 soil moisture, bit4 water level (always set)
// then the values of the set bits, in bit order, no padding.
#define BIT_PRESSURE   (1u << 0)    // float, 4 bytes
#define BIT_NOISE      (1u << 1)    // int16, 2 bytes
#define BIT_UV         (1u << 2)    // int16, 2 bytes
#define BIT_SOIL       (1u << 3)    // float, 4 bytes
#define BIT_WATER      (1u << 4)    // float, 4 bytes
#define FRAME_MAX      17           // 1 + 4 + 2 + 2 + 4 + 4

static const uint8_t FIELD_SIZE[5] = { 4, 2, 2, 4, 4 };

// Length of a frame, from its MASK byte.
static size_t frame_len(uint8_t mask) {
    size_t n = 1;
    for (int b = 0; b < 5; b++) if (mask & (1u << b)) n += FIELD_SIZE[b];
    return n;
}

static StreamBufferHandle_t sb;

static inline long long now_ms(void) { return esp_timer_get_time() / 1000; }

// Random float in [lo, hi], two decimals.
static float rand_f(float lo, float hi) {
    return lo + (float)(esp_random() % 10001) / 10000.0f * (hi - lo);
}
// Random integer in [lo, hi].
static int16_t rand_i(int lo, int hi) {
    return (int16_t)(lo + (int)(esp_random() % (uint32_t)(hi - lo + 1)));
}

/* ---------- Task 1: producer ---------- */
static void producer_task(void *pv) {
    TickType_t last = xTaskGetTickCount();
    while (1) {
        vTaskDelayUntil(&last, pdMS_TO_TICKS(PRODUCE_MS));        // every 500 ms

        // Generate the values.
        float   pressure = rand_f(1000.0f, 1100.0f);
        int16_t noise    = rand_i(30, 100);
        int16_t uv       = rand_i(0, 11);
        float   soil     = rand_f(0.0f, 100.0f);
        float   water    = rand_f(0.0f, 5.0f);

        // Water level always; each other sensor included at random.
        uint8_t mask = BIT_WATER | (uint8_t)(esp_random() & 0x0F);

        // Build the frame: MASK, then each selected value in bit order (memcpy).
        uint8_t frame[FRAME_MAX];
        size_t n = 0;
        frame[n++] = mask;
        if (mask & BIT_PRESSURE) { memcpy(&frame[n], &pressure, sizeof(pressure)); n += sizeof(pressure); }
        if (mask & BIT_NOISE)    { memcpy(&frame[n], &noise,    sizeof(noise));    n += sizeof(noise); }
        if (mask & BIT_UV)       { memcpy(&frame[n], &uv,       sizeof(uv));       n += sizeof(uv); }
        if (mask & BIT_SOIL)     { memcpy(&frame[n], &soil,     sizeof(soil));     n += sizeof(soil); }
        if (mask & BIT_WATER)    { memcpy(&frame[n], &water,    sizeof(water));    n += sizeof(water); }

        // Zero timeout: never wait. A frame is either sent whole or not at all.
        size_t sent = xStreamBufferSend(sb, frame, n, 0);
        printf("[%6lld ms] Task 1: sent frame mask 0x%02X, %u bytes%s\n", now_ms(), mask, (unsigned)n,
               sent == n ? "" : "  (buffer full, partly or not sent!)");
    }
}

/* ---------- Task 2: consumer ---------- */
static void print_frame(const uint8_t *f, int idx) {
    uint8_t mask = f[0];
    size_t pos = 1;
    printf("  Frame %d (mask 0x%02X, %u bytes):\n", idx, mask, (unsigned)frame_len(mask));
    if (mask & BIT_PRESSURE) { float v;   memcpy(&v, &f[pos], 4); pos += 4; printf("    Pressure: %.2f hPa\n", v); }
    if (mask & BIT_NOISE)    { int16_t v; memcpy(&v, &f[pos], 2); pos += 2; printf("    Noise Level: %d dB\n", v); }
    if (mask & BIT_UV)       { int16_t v; memcpy(&v, &f[pos], 2); pos += 2; printf("    UV Index: %d\n", v); }
    if (mask & BIT_SOIL)     { float v;   memcpy(&v, &f[pos], 4); pos += 4; printf("    Soil Moisture: %.2f %%\n", v); }
    if (mask & BIT_WATER)    { float v;   memcpy(&v, &f[pos], 4); pos += 4; printf("    Water Level: %.2f meters\n", v); }
}

static void consumer_task(void *pv) {
    uint8_t rx[SB_SIZE * 2];          // accumulator: holds a partial frame between reads
    size_t  have = 0;
    TickType_t last = xTaskGetTickCount();
    while (1) {
        vTaskDelayUntil(&last, pdMS_TO_TICKS(CONSUME_MS));        // every 1 s

        // Read whatever bytes are available (no waiting) and append them to the accumulator.
        size_t got = xStreamBufferReceive(sb, rx + have, sizeof(rx) - have, 0);
        have += got;
        printf("[%6lld ms] Task 2: read %u bytes (%u held over)\n", now_ms(), (unsigned)got, (unsigned)(have - got));

        // Decode every complete frame. The MASK byte gives each frame's length.
        size_t pos = 0;
        int frames = 0;
        while (pos < have) {
            uint8_t mask = rx[pos];
            if (!(mask & BIT_WATER) || (mask & 0xE0)) {           // invalid MASK: resync by skipping one byte
                printf("  bad MASK 0x%02X skipped\n", mask);
                pos++;
                continue;
            }
            size_t len = frame_len(mask);
            if (pos + len > have) break;                           // incomplete frame: wait for the rest
            print_frame(&rx[pos], ++frames);
            pos += len;
        }
        // Keep any partial frame at the start of the accumulator.
        memmove(rx, rx + pos, have - pos);
        have -= pos;
        printf("  -> %d frame(s) decoded\n", frames);
    }
}

void app_main(void) {
    sb = xStreamBufferCreate(SB_SIZE, SB_TRIGGER);               // 64-byte byte stream
    printf("Flood-warning node ready, stream buffer %d bytes, tick rate %d Hz\n", SB_SIZE, (int)configTICK_RATE_HZ);
    xTaskCreate(consumer_task, "Task 2", 4096, NULL, PRIO_CONSUMER, NULL);
    xTaskCreate(producer_task, "Task 1", 4096, NULL, PRIO_PRODUCER, NULL);
}