#include <Arduino.h>
#include <WiFi.h>
#include <HTTPClient.h>
#include <math.h>
#include <time.h>
#include <string.h>
#include <stdio.h>
#include <WiFiManager.h>
#include <Preferences.h>

#define UART_RX_PIN 17
#define UART_TX_PIN 16
#define SYNC_PIN    22

#define ACCEL_SANITY_LIMIT_MS2  200.0f

HardwareSerial S3_UART(2);

const int   CORE_ID   = 2;
const char* DEVICE_ID = "ESP32_2";
String serverIP = "10.242.177.74";
String serverUrl = "http://10.242.177.74:5000/data";
Preferences preferences;

// ============================================================
// STRUCTS & FORWARD DECLARATIONS (declared early for Arduino preprocessor)
// ============================================================
struct AxisStats {
    float max_disp, min_disp, peak_disp, p2p_disp, rms_disp;
    float max_vel, min_vel, peak_vel, p2p_vel, rms_vel;
};

AxisStats calculateIntegrationStats(float *rawData, double meanVal, double actualSampleRate, bool extractPeaksFlag);

const unsigned long timestep_1 = 8000;
const unsigned long timestep_2 = 8000;

TaskHandle_t acquisitionTaskHandle = NULL;
TaskHandle_t wifiTaskHandle        = NULL;

char rxBuffer[128];
int  rxIndex = 0;

const int FFT_N = 512;

float rawAz[FFT_N];
float rawAx[FFT_N]; // Added X axis buffer for integration
float rawAy[FFT_N]; // Added Y axis buffer for integration
int   rawBufIdx   = 0;
int   storedCount = 0;

float  maxAz = 0.0, minAz = 0.0, rangeAz = 0.0;
double meanAz = 0.0, M2 = 0.0, M3 = 0.0, M4 = 0.0, sumSq = 0.0;
unsigned long sampleCount = 0;
bool firstSample = true;

float  maxAx = 0.0, minAx = 0.0;
double sumAx = 0.0;

float  maxAy = 0.0, minAy = 0.0;
double sumAy = 0.0;

double vReal[FFT_N], vImag[FFT_N];
float  peakFreq[5], peakMag[5];

struct DataPayload {
  int           coreID;
  unsigned long samples;
  float         sampleRate;
  unsigned long recordStart;
  unsigned long recordStop;
  float         maxZ, minZ, meanZ, stdDevZ, skewnessZ, kurtosisZ;
  float         maxX, minX, meanX;
  float         maxY, minY, meanY;
  float         peakFreq[5];
  float         peakMag[5];
  
  // Displacement
  float disp_max_x, disp_min_x, disp_peak_x, disp_p2p_x, disp_rms_x;
  float disp_max_y, disp_min_y, disp_peak_y, disp_p2p_y, disp_rms_y;
  float disp_max_z, disp_min_z, disp_peak_z, disp_p2p_z, disp_rms_z;
  
  // Velocity
  float vel_max_x, vel_min_x, vel_peak_x, vel_p2p_x, vel_rms_x;
  float vel_max_y, vel_min_y, vel_peak_y, vel_p2p_y, vel_rms_y;
  float vel_max_z, vel_min_z, vel_peak_z, vel_p2p_z, vel_rms_z;

  // Diagnostics
  float cutoff_hz;
  int   valid_fft_samples;
};

#define QUEUE_DEPTH 300
QueueHandle_t dataQueue;

bool parseLine(char *line, float *ax, float *ay, float *az) {
  char *ptr = line;
  ptr = strchr(ptr, ','); if (!ptr) return false; ptr++;
  ptr = strchr(ptr, ','); if (!ptr) return false; ptr++;
  *ax = atof(ptr);
  ptr = strchr(ptr, ','); if (!ptr) return false; ptr++;
  *ay = atof(ptr);
  ptr = strchr(ptr, ','); if (!ptr) return false; ptr++;
  *az = atof(ptr);
  return true;
}

void resetStatistics() {
  maxAz = 0.0; minAz = 0.0; rangeAz = 0.0;
  meanAz = 0.0; M2 = 0.0; M3 = 0.0; M4 = 0.0; sumSq = 0.0;
  maxAx = 0.0; minAx = 0.0; sumAx = 0.0;
  maxAy = 0.0; minAy = 0.0; sumAy = 0.0;
  sampleCount = 0; storedCount = 0; rawBufIdx = 0; firstSample = true;
  for (int i = 0; i < 5; i++) { peakFreq[i] = 0.0; peakMag[i] = 0.0; }
}

void updateStatistics(float ax, float ay, float az) {
  if (fabsf(az) > ACCEL_SANITY_LIMIT_MS2 || fabsf(ax) > ACCEL_SANITY_LIMIT_MS2 || fabsf(ay) > ACCEL_SANITY_LIMIT_MS2) return;

  if (firstSample) {
    maxAz = az; minAz = az;
    maxAx = ax; minAx = ax;
    maxAy = ay; minAy = ay;
    firstSample = false;
  } else {
    if (az > maxAz) maxAz = az;
    if (az < minAz) minAz = az;
    if (ax > maxAx) maxAx = ax;
    if (ax < minAx) minAx = ax;
    if (ay > maxAy) maxAy = ay;
    if (ay < minAy) minAy = ay;
  }
  rangeAz = maxAz - minAz;
  sumAx  += ax;
  sumAy  += ay;
  sampleCount++;

  // Robust one-pass calculation of mean, variance, skewness, and kurtosis
  double delta = az - meanAz;
  double delta_n = delta / sampleCount;
  double delta_n2 = delta_n * delta_n;
  double term1 = delta * delta_n * (sampleCount - 1);

  meanAz += delta_n;
  M4 += term1 * delta_n2 * ((double)sampleCount * sampleCount - 3.0 * sampleCount + 3.0) 
        + 6.0 * delta_n2 * M2 - 4.0 * delta_n * M3;
  M3 += term1 * delta_n * ((double)sampleCount - 2.0) - 3.0 * delta_n * M2;
  M2 += term1;
  sumSq += (double)az * (double)az;

  // Rolling circular buffer storing the latest FFT_N (512) samples for FFT analysis
  rawAz[rawBufIdx] = az;
  rawAx[rawBufIdx] = ax;
  rawAy[rawBufIdx] = ay;
  rawBufIdx = (rawBufIdx + 1) % FFT_N;
  if (storedCount < FFT_N) storedCount++;
}

void processUARTForRecording() {
  while (S3_UART.available()) {
    char c = S3_UART.read();
    if (c == '\n') {
      rxBuffer[rxIndex] = '\0';
      if (rxIndex > 0) {
        float ax, ay, az;
        if (parseLine(rxBuffer, &ax, &ay, &az)) {
          updateStatistics(ax, ay, az);
        }
      }
      rxIndex = 0;
    } else if (c == '\r') {
    } else {
      if (rxIndex < (int)sizeof(rxBuffer) - 1) rxBuffer[rxIndex++] = c;
      else rxIndex = 0;
    }
  }
}

void clearUARTBuffer() {
  while (S3_UART.available()) S3_UART.read();
  rxIndex = 0;
}

void alignUARTBuffer() {
  clearUARTBuffer();
  unsigned long start = millis();
  while(millis() - start < 100) {
    if (S3_UART.available() && S3_UART.read() == '\n') {
      rxIndex = 0;
      return;
    }
  }
}

// Forward & Inverse FFT (dir = 1 for forward, -1 for inverse)
void computeFFT(double *real, double *imag, int n, int dir) {
  int j = 0;
  for (int i = 1; i < n; i++) {
    int bit = n >> 1;
    while (j & bit) { j ^= bit; bit >>= 1; }
    j ^= bit;
    if (i < j) {
      double tr = real[i]; real[i] = real[j]; real[j] = tr;
      double ti = imag[i]; imag[i] = imag[j]; imag[j] = ti;
    }
  }
  for (int len = 2; len <= n; len <<= 1) {
    double angle = -2.0 * PI / len;
    if (dir == -1) angle = -angle; // INVERSE FFT
    double wLR = cos(angle), wLI = sin(angle);
    for (int i = 0; i < n; i += len) {
      double wR = 1.0, wI = 0.0;
      for (int k = 0; k < len / 2; k++) {
        int ei = i + k, oi = i + k + len / 2;
        double uR = real[ei], uI = imag[ei];
        double vR = real[oi] * wR - imag[oi] * wI;
        double vI = real[oi] * wI + imag[oi] * wR;
        real[ei] = uR + vR; imag[ei] = uI + vI;
        real[oi] = uR - vR; imag[oi] = uI - vI;
        double nR = wR * wLR - wI * wLI;
        double nI = wR * wLI + wI * wLR;
        wR = nR; wI = nI;
      }
    }
  }
  if (dir == -1) {
    for (int i = 0; i < n; i++) {
      real[i] /= n;
      imag[i] /= n;
    }
  }
}

AxisStats calculateIntegrationStats(float *rawData, double meanVal, double actualSampleRate, bool extractPeaksFlag) {
    AxisStats stats = {0};
    double cutoff_hz = 2.0; 
    
    if (storedCount < FFT_N) return stats;

    static double vR_temp[FFT_N];
    static double vI_temp[FFT_N];
    
    // 1. Prepare Hanning-windowed time-domain data (chronological order from circular buffer)
    for (int i = 0; i < FFT_N; i++) {
        int idx = (rawBufIdx + i) % FFT_N;
        double sample = rawData[idx] - meanVal;
        double window = 0.5 * (1.0 - cos(2.0 * PI * i / (FFT_N - 1)));
        vReal[i] = sample * window;
        vImag[i] = 0.0;
    }

    // 2. Forward FFT
    computeFFT(vReal, vImag, FFT_N, 1);
    
    // Extract Spectral Peaks for Output (Z-axis only by default)
    if (extractPeaksFlag) {
        for (int i = 0; i < 5; i++) { peakFreq[i] = 0.0; peakMag[i] = 0.0; }
        for (int k = 1; k < FFT_N / 2; k++) {
            double freq = k * actualSampleRate / FFT_N;
            double mag = (sqrt(vReal[k]*vReal[k] + vImag[k]*vImag[k]) * 4.0) / FFT_N;
            for (int p = 0; p < 5; p++) {
                if (mag > peakMag[p]) {
                    for (int q = 4; q > p; q--) { peakMag[q] = peakMag[q-1]; peakFreq[q] = peakFreq[q-1]; }
                    peakMag[p] = mag; peakFreq[p] = freq; break;
                }
            }
        }
    }

    // 3a. Velocity frequency domain integration: vel = A / (j*w)
    for (int k = 0; k < FFT_N; k++) {
        double f = k * actualSampleRate / FFT_N;
        if (k >= FFT_N / 2) f = (k - FFT_N) * actualSampleRate / FFT_N;
        
        if (abs(f) < cutoff_hz) {
            vR_temp[k] = 0.0; vI_temp[k] = 0.0;
        } else {
            double omega = 2.0 * PI * f;
            vR_temp[k] = vImag[k] / omega;
            vI_temp[k] = -vReal[k] / omega;
        }
    }
    computeFFT(vR_temp, vI_temp, FFT_N, -1);
    
    // Velocity stats (Center 50% only to avoid edge division by zero)
    int start_w = FFT_N / 4;
    int end_w   = 3 * FFT_N / 4;
    double max_v = -1e9, min_v = 1e9, sum_sq_v = 0;
    int count_v = 0;

    for (int i = start_w; i < end_w; i++) {
        double window = 0.5 * (1.0 - cos(2.0 * PI * i / (FFT_N - 1)));
        double v = vR_temp[i] / window;
        if (v > max_v) max_v = v;
        if (v < min_v) min_v = v;
        sum_sq_v += v * v;
        count_v++;
    }
    if (count_v > 0) {
        stats.max_vel = max_v; stats.min_vel = min_v;
        stats.peak_vel = max(abs(max_v), abs(min_v));
        stats.p2p_vel = max_v - min_v;
        stats.rms_vel = sqrt(sum_sq_v / count_v);
    }

    // 3b. Displacement frequency domain integration: disp = A / (-w^2)
    for (int k = 0; k < FFT_N; k++) {
        double f = k * actualSampleRate / FFT_N;
        if (k >= FFT_N / 2) f = (k - FFT_N) * actualSampleRate / FFT_N;
        
        if (abs(f) < cutoff_hz) {
            vR_temp[k] = 0.0; vI_temp[k] = 0.0;
        } else {
            double omega = 2.0 * PI * f;
            vR_temp[k] = -vReal[k] / (omega * omega);
            vI_temp[k] = -vImag[k] / (omega * omega);
        }
    }
    computeFFT(vR_temp, vI_temp, FFT_N, -1);

    // Displacement stats
    double max_d = -1e9, min_d = 1e9, sum_sq_d = 0;
    int count_d = 0;

    for (int i = start_w; i < end_w; i++) {
        double window = 0.5 * (1.0 - cos(2.0 * PI * i / (FFT_N - 1)));
        double d_mm = (vR_temp[i] / window) * 1000.0;
        if (d_mm > max_d) max_d = d_mm;
        if (d_mm < min_d) min_d = d_mm;
        sum_sq_d += d_mm * d_mm;
        count_d++;
    }
    if (count_d > 0) {
        stats.max_disp = max_d; stats.min_disp = min_d;
        stats.peak_disp = max(abs(max_d), abs(min_d));
        stats.p2p_disp = max_d - min_d;
        stats.rms_disp = sqrt(sum_sq_d / count_d);
    }

    return stats;
}

double calculateSkewness() {
  if (sampleCount < 3 || M2 <= 0.0) return 0.0;
  return sqrt((double)sampleCount) * M3 / pow(M2, 1.5);
}

double calculateKurtosis() {
  if (sampleCount < 4 || M2 <= 0.0) return 0.0;
  return ((double)sampleCount * M4) / (M2 * M2) - 3.0;
}

void packageAndSendPayload(unsigned long recordStartMs, unsigned long recordStopMs) {
  double durationSec = (recordStopMs - recordStartMs) / 1000.0;
  if (durationSec <= 0.0) durationSec = timestep_1 / 1000.0;
  double sampleRate  = (durationSec > 0.0) ? sampleCount / durationSec : 0.0;
  
  double variance = 0.0, stdDev = 0.0, skewness = 0.0, kurtosis = 0.0;
  if (sampleCount > 1) { variance = M2 / (sampleCount - 1); stdDev = sqrt(variance); }
  if (sampleCount > 0) { skewness = calculateSkewness(); kurtosis = calculateKurtosis(); }
  double meanAx_val = (sampleCount > 0) ? (sumAx / sampleCount) : 0.0;
  double meanAy_val = (sampleCount > 0) ? (sumAy / sampleCount) : 0.0;

  double actualSampleRate = (durationSec > 0.0) ? (sampleCount / durationSec) : 800.0;
  
  // Z-Axis integration & Spectral Peaks
  AxisStats zStats = calculateIntegrationStats(rawAz, meanAz, actualSampleRate, true);
  // X-Axis integration (No Spectral Peaks extracted)
  AxisStats xStats = calculateIntegrationStats(rawAx, meanAx_val, actualSampleRate, false);
  // Y-Axis integration (No Spectral Peaks extracted)
  AxisStats yStats = calculateIntegrationStats(rawAy, meanAy_val, actualSampleRate, false);

  DataPayload payload;
  payload.coreID      = CORE_ID;
  payload.samples     = sampleCount;
  payload.sampleRate  = (float)sampleRate;
  payload.recordStart = recordStartMs;
  payload.recordStop  = recordStopMs;
  payload.maxZ        = maxAz;
  payload.minZ        = minAz;
  payload.meanZ       = (float)meanAz;
  payload.stdDevZ     = (float)stdDev;
  payload.skewnessZ   = (float)skewness;
  payload.kurtosisZ   = (float)kurtosis;
  payload.maxX        = maxAx;
  payload.minX        = minAx;
  payload.meanX       = (float)meanAx_val;
  payload.maxY        = maxAy;
  payload.minY        = minAy;
  payload.meanY       = (float)meanAy_val;
  for (int i = 0; i < 5; i++) {
    payload.peakFreq[i] = peakFreq[i];
    payload.peakMag[i]  = peakMag[i];
  }

  // Assign Z Stats
  payload.disp_max_z = zStats.max_disp; payload.disp_min_z = zStats.min_disp;
  payload.disp_peak_z = zStats.peak_disp; payload.disp_p2p_z = zStats.p2p_disp; payload.disp_rms_z = zStats.rms_disp;
  payload.vel_max_z = zStats.max_vel; payload.vel_min_z = zStats.min_vel;
  payload.vel_peak_z = zStats.peak_vel; payload.vel_p2p_z = zStats.p2p_vel; payload.vel_rms_z = zStats.rms_vel;

  // Assign X Stats
  payload.disp_max_x = xStats.max_disp; payload.disp_min_x = xStats.min_disp;
  payload.disp_peak_x = xStats.peak_disp; payload.disp_p2p_x = xStats.p2p_disp; payload.disp_rms_x = xStats.rms_disp;
  payload.vel_max_x = xStats.max_vel; payload.vel_min_x = xStats.min_vel;
  payload.vel_peak_x = xStats.peak_vel; payload.vel_p2p_x = xStats.p2p_vel; payload.vel_rms_x = xStats.rms_vel;

  // Assign Y Stats
  payload.disp_max_y = yStats.max_disp; payload.disp_min_y = yStats.min_disp;
  payload.disp_peak_y = yStats.peak_disp; payload.disp_p2p_y = yStats.p2p_disp; payload.disp_rms_y = yStats.rms_disp;
  payload.vel_max_y = yStats.max_vel; payload.vel_min_y = yStats.min_vel;
  payload.vel_peak_y = yStats.peak_vel; payload.vel_p2p_y = yStats.p2p_vel; payload.vel_rms_y = yStats.rms_vel;

  payload.cutoff_hz = 2.0f; // Documented cutoff
  payload.valid_fft_samples = min(FFT_N / 2, storedCount); // Valid samples evaluated in window

  if (xQueueSend(dataQueue, &payload, 0) != pdTRUE) {
    Serial.println("[WARN] Queue full! Dropping payload.");
  } else {
    Serial.println("[INFO] Stats queued for transmission.");
  }
}

void acquisitionTask(void *parameter) {
  unsigned long cycleNum = 0;
  Serial.println("[ESP32_2] Acquisition task initialized. Monitoring SYNC pin for handover...");

  while (true) {
    bool waitingLow = false;
    while (digitalRead(SYNC_PIN) == LOW) {
      if (!waitingLow) {
        Serial.println("\n[ESP32_2] STANDBY: SYNC pin is LOW. Waiting for ESP32_1 cycle to activate...");
        waitingLow = true;
      }
      clearUARTBuffer();
      vTaskDelay(10);
    }

    Serial.println("\n[ESP32_2] STANDBY: ESP32_1 is NOW RECORDING (SYNC Pin is HIGH)...");
    while (digitalRead(SYNC_PIN) == HIGH) {
      clearUARTBuffer();
      vTaskDelay(1);
    }

    // SYNC transitioned from HIGH to LOW -> ESP32_1 finished, now ESP32_2 records!
    cycleNum++;
    resetStatistics();
    alignUARTBuffer(); 
    unsigned long recordStartMs = millis();

    Serial.println("\n============================================================");
    Serial.printf(">>> [ACTIVE RECORDING: ESP32_2] (Cycle #%lu) STARTED <<<\n", cycleNum);
    Serial.printf("    Node   : ESP32_2 (CORE 2)\n");
    Serial.printf("    Status : RECORDING IN PROGRESS (8.0s window)\n");
    Serial.printf("    Sync   : SYNC Pin is LOW (ESP32_1 is in STANDBY)\n");
    Serial.println("============================================================");

    while ((millis() - recordStartMs < timestep_1) && (digitalRead(SYNC_PIN) == LOW)) {
      processUARTForRecording();
      taskYIELD();
    }

    unsigned long recordStopMs = millis();

    Serial.println("------------------------------------------------------------");
    Serial.printf("--- [RECORDING FINISHED: ESP32_2] (Cycle #%lu) ---\n", cycleNum);
    Serial.printf("    Collected: %lu samples (%.2fs duration)\n", sampleCount, (recordStopMs - recordStartMs) / 1000.0f);
    Serial.printf("    Handover : Returning recording turn to ESP32_1\n");
    Serial.println("------------------------------------------------------------");

    packageAndSendPayload(recordStartMs, recordStopMs);
  }
}

void networkTask(void *parameter) {
  DataPayload payload;
  int consecutiveFailures = 0;

  while (true) {
    if (xQueueReceive(dataQueue, &payload, portMAX_DELAY) == pdTRUE) {
      if (WiFi.status() != WL_CONNECTED) {
        Serial.println("\n[ESP32_2] [WIFI] Connection lost! Attempting reconnection...");
        while (WiFi.status() != WL_CONNECTED) {
          WiFi.disconnect();
          vTaskDelay(pdMS_TO_TICKS(500));
          WiFi.reconnect();
          Serial.printf("[ESP32_2] [WIFI] Connecting to '%s'...\n", WiFi.SSID().c_str());
          vTaskDelay(pdMS_TO_TICKS(5000));
        }
        Serial.printf("[ESP32_2] [WIFI] Reconnected successfully! IP: %s\n", WiFi.localIP().toString().c_str());
      }

      char jsonPayload[2560]; // Increased buffer size for larger payload
      snprintf(jsonPayload, sizeof(jsonPayload),
          "{\"core\":%d,\"samples\":%lu,\"sample_rate\":%.3f,"
          "\"record_start\":%lu,\"record_stop\":%lu,"
          "\"max\":%.6f,\"min\":%.6f,\"mean\":%.6f,"
          "\"std_dev\":%.6f,\"skewness\":%.6f,\"kurtosis\":%.6f,"
          "\"max_x\":%.6f,\"min_x\":%.6f,\"mean_x\":%.6f,"
          "\"max_y\":%.6f,\"min_y\":%.6f,\"mean_y\":%.6f,"
          "\"freq\":[%.3f,%.3f,%.3f,%.3f,%.3f],"
          "\"mag\":[%.6f,%.6f,%.6f,%.6f,%.6f],"
          "\"disp_x_mm\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"disp_y_mm\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"disp_z_mm\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"vel_x_ms\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"vel_y_ms\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"vel_z_ms\":{\"max\":%.4f,\"min\":%.4f,\"peak\":%.4f,\"p2p\":%.4f,\"rms\":%.4f},"
          "\"diag\":{\"cutoff_hz\":%.2f,\"valid_samples\":%d}}",
          payload.coreID, payload.samples, payload.sampleRate,
          payload.recordStart, payload.recordStop,
          payload.maxZ, payload.minZ, payload.meanZ,
          payload.stdDevZ, payload.skewnessZ, payload.kurtosisZ,
          payload.maxX, payload.minX, payload.meanX,
          payload.maxY, payload.minY, payload.meanY,
          payload.peakFreq[0], payload.peakFreq[1], payload.peakFreq[2], payload.peakFreq[3], payload.peakFreq[4],
          payload.peakMag[0], payload.peakMag[1], payload.peakMag[2], payload.peakMag[3], payload.peakMag[4],
          payload.disp_max_x, payload.disp_min_x, payload.disp_peak_x, payload.disp_p2p_x, payload.disp_rms_x,
          payload.disp_max_y, payload.disp_min_y, payload.disp_peak_y, payload.disp_p2p_y, payload.disp_rms_y,
          payload.disp_max_z, payload.disp_min_z, payload.disp_peak_z, payload.disp_p2p_z, payload.disp_rms_z,
          payload.vel_max_x, payload.vel_min_x, payload.vel_peak_x, payload.vel_p2p_x, payload.vel_rms_x,
          payload.vel_max_y, payload.vel_min_y, payload.vel_peak_y, payload.vel_p2p_y, payload.vel_rms_y,
          payload.vel_max_z, payload.vel_min_z, payload.vel_peak_z, payload.vel_p2p_z, payload.vel_rms_z,
          payload.cutoff_hz, payload.valid_fft_samples);

      const int MAX_RETRIES   = 3;
      const int RETRY_DELAY_S = 10;
      bool posted = false;
      WiFiClient client;
      
      Serial.printf("[ESP32_2] [HTTP] Sending payload (%lu samples, %.1f Hz) to %s...\n",
                    payload.samples, payload.sampleRate, serverUrl.c_str());

      for (int attempt = 1; attempt <= MAX_RETRIES && !posted; attempt++) {
        HTTPClient http;
        http.begin(client, serverUrl.c_str());
        http.addHeader("Content-Type", "application/json");
        http.setTimeout(5000);

        int httpResponseCode = http.POST(jsonPayload);
        if (httpResponseCode > 0) {
          posted = true;
          consecutiveFailures = 0;
          Serial.printf("[ESP32_2] [HTTP] Transmission successful! (HTTP Code: %d)\n", httpResponseCode);
        } else {
          Serial.printf("[ESP32_2] [HTTP ERROR] Attempt %d/%d failed! Code: %d (%s)\n",
                        attempt, MAX_RETRIES, httpResponseCode, http.errorToString(httpResponseCode).c_str());
        }
        http.end();
        if (!posted && attempt < MAX_RETRIES) vTaskDelay(pdMS_TO_TICKS(RETRY_DELAY_S * 1000));
      }

      if (!posted) {
        consecutiveFailures++;
        Serial.printf("[ESP32_2] [HTTP ERROR] All %d attempts failed (Consecutive failures: %d)\n",
                      MAX_RETRIES, consecutiveFailures);
        if (consecutiveFailures >= 10) {
          Serial.println("[ESP32_2] [CRITICAL] 10 consecutive transmission failures! Restarting ESP32...");
          vTaskDelay(pdMS_TO_TICKS(2000));
          ESP.restart();
        }
      }
    }
  }
}

void setup() {
  Serial.begin(115200);
  delay(1000);

  Serial.println("\n============================================================");
  Serial.println("           ESP32_2 (CORE 2) INITIALIZATION                  ");
  Serial.println("============================================================");

  pinMode(SYNC_PIN, INPUT_PULLDOWN);

  S3_UART.setRxBufferSize(2048);
  S3_UART.begin(460800, SERIAL_8N1, UART_RX_PIN, UART_TX_PIN);

  dataQueue = xQueueCreate(QUEUE_DEPTH, sizeof(DataPayload));

  WiFi.mode(WIFI_STA);

  preferences.begin("cirus-app", false);
  serverIP = preferences.getString("serverIP", "10.242.177.74");

  WiFiManager wm;
  WiFiManagerParameter custom_server_ip("server", "Server", serverIP.c_str(), 40);
  wm.addParameter(&custom_server_ip);

  Serial.println("[ESP32_2] [WIFI] Connecting to WiFi via WiFiManager...");
  Serial.println("[ESP32_2] [WIFI] If portal needed, connect to AP: 'ESP32_2_Config'");

  if (!wm.autoConnect("ESP32_2_Config")) {
    Serial.println("[ESP32_2] [WIFI ERROR] Failed to connect or config timeout. Restarting...");
    delay(3000); ESP.restart();
  }

  serverIP = custom_server_ip.getValue();
  preferences.putString("serverIP", serverIP);
  serverUrl = "http://" + serverIP + ":5000/data";

  Serial.println("------------------------------------------------------------");
  Serial.println("[ESP32_2] [WIFI] CONNECTED SUCCESSFULLY!");
  Serial.printf("[ESP32_2] [WIFI] Connected SSID : %s\n", WiFi.SSID().c_str());
  Serial.printf("[ESP32_2] [WIFI] Assigned IP    : %s\n", WiFi.localIP().toString().c_str());
  Serial.printf("[ESP32_2] [WIFI] Gateway IP     : %s\n", WiFi.gatewayIP().toString().c_str());
  Serial.printf("[ESP32_2] [WIFI] Signal (RSSI)  : %d dBm\n", WiFi.RSSI());
  Serial.printf("[ESP32_2] [WIFI] Target Server  : %s\n", serverUrl.c_str());
  Serial.println("------------------------------------------------------------");

  xTaskCreatePinnedToCore(acquisitionTask, "Acq_Task",  12000, NULL, 2, &acquisitionTaskHandle, 1);
  xTaskCreatePinnedToCore(networkTask,     "Net_Task",  12000, NULL, 1, &wifiTaskHandle,        0);
}

void loop() { vTaskDelay(1000); }