// ============================================================
//  esp32_s3_sender.ino  — PRODUCTION VERSION (FIFO Enabled)
// ============================================================

#include <Arduino.h>
#include <Wire.h>

// ============================================================
// USER-DEFINED PARAMETERS
// ============================================================
const int   SAMPLE_RATE      = 800;   // Changed to 800 Hz (ADXL345 natively supported)
const float X_Scaling_Factor = 1.0f;
const float Y_Scaling_Factor = 1.0f;
const float Z_Scaling_Factor = 1.0f;

// ============================================================
// PIN DEFINITIONS
// ============================================================
#define UART_TX_PIN  15
#define UART_RX_PIN  16

#define I2C_SDA_PIN   8
#define I2C_SCL_PIN   9

#define ADXL_CS_PIN   10
#define ADXL_ADDR_PIN 14

// ============================================================
// ADXL345 REGISTERS & SETTINGS
// ============================================================
#define REG_DEVID        0x00
#define REG_BW_RATE      0x2C
#define REG_POWER_CTL    0x2D
#define REG_DATA_FORMAT  0x31
#define REG_DATAX0       0x32
#define REG_FIFO_CTL     0x38
#define REG_FIFO_STATUS  0x39

#define ADXL345_ADDR_LOW   0x53
#define ADXL345_ADDR_HIGH  0x1D
uint8_t ADXL345_ADDR = ADXL345_ADDR_LOW;

const float ADXL345_SCALE_MS2 = 0.0039f * 9.80665f;

HardwareSerial ReceiverUART(1);

static bool     sensorOnline        = false;
static uint32_t totalSamples        = 0;
static uint32_t totalReadErrors     = 0;
static uint32_t packetId            = 0;
static uint32_t fifoOverflows       = 0;

// ============================================================
// REAL-TIME INTEGRATION (Displacement tracking for live display)
// ============================================================
// High-pass filter cutoff fc = 2.0 Hz, sample rate fs = 800 Hz
const float HPF_ALPHA = 0.9845f;
const float DT        = 1.0f / (float)SAMPLE_RATE; // 0.00125 s

static float prev_ax_raw = 0.0f, prev_ay_raw = 0.0f, prev_az_raw = 0.0f;
static float prev_ax_hp  = 0.0f, prev_ay_hp  = 0.0f, prev_az_hp  = 0.0f;
static float vel_x = 0.0f, vel_y = 0.0f, vel_z = 0.0f;
static float disp_x = 0.0f, disp_y = 0.0f, disp_z = 0.0f;

// Window tracking for 1-second Peak-to-Peak (P2P) displacement
static float win_disp_x_min = 1e9f, win_disp_x_max = -1e9f;
static float win_disp_y_min = 1e9f, win_disp_y_max = -1e9f;
static float win_disp_z_min = 1e9f, win_disp_z_max = -1e9f;

static bool adxl_write(uint8_t reg, uint8_t val) {
  Wire.beginTransmission(ADXL345_ADDR);
  Wire.write(reg);
  Wire.write(val);
  return (Wire.endTransmission(true) == 0);
}

static bool adxl_read(uint8_t reg, uint8_t *buf, uint8_t len) {
  Wire.beginTransmission(ADXL345_ADDR);
  Wire.write(reg);
  if (Wire.endTransmission(true) != 0) return false;
  if (Wire.requestFrom(ADXL345_ADDR, len) < len) return false;
  for (uint8_t i = 0; i < len; i++) buf[i] = Wire.read();
  return true;
}

static bool detect_adxl_address(bool verbose = true) {
  pinMode(ADXL_CS_PIN, OUTPUT);
  digitalWrite(ADXL_CS_PIN, HIGH);
  pinMode(ADXL_ADDR_PIN, OUTPUT);
  digitalWrite(ADXL_ADDR_PIN, LOW);
  delay(5);

  uint8_t addresses[] = { ADXL345_ADDR_LOW, ADXL345_ADDR_HIGH };
  for (int i = 0; i < 2; i++) {
    ADXL345_ADDR = addresses[i];
    uint8_t devId = 0;
    if (adxl_read(REG_DEVID, &devId, 1) && devId == 0xE5) {
      if (verbose) Serial.printf("[ADXL] Detected via I2C at 0x%02X (DEVID=0xE5).\n", ADXL345_ADDR);
      return true;
    }
  }

  if (verbose) {
    int i2cFound = 0;
    Serial.print("[ADXL DIAG] I2C scan (SDA=8, SCL=9): ");
    for (uint8_t addr = 0x03; addr <= 0x77; addr++) {
      Wire.beginTransmission(addr);
      if (Wire.endTransmission(true) == 0) {
        Serial.printf("0x%02X ", addr);
        i2cFound++;
      }
    }
    if (i2cFound == 0) Serial.print("none");
    Serial.println(" (expected 0x53 or 0x1D)");
  }
  return false;
}

static bool configure_adxl() {
  // 800 Hz ODR (0x0D)
  if (!adxl_write(REG_BW_RATE, 0x0D)) return false;
  // Full-resolution, ±16g
  if (!adxl_write(REG_DATA_FORMAT, 0x0B)) return false;
  // FIFO: Stream Mode (0x80)
  if (!adxl_write(REG_FIFO_CTL, 0x80)) return false;
  // Enable measurement mode
  if (!adxl_write(REG_POWER_CTL, 0x08)) return false;
  return true;
}

void samplingTask(void *param) {
  // Poll FIFO every 10ms (at 800Hz, generates ~8 samples per poll)
  const TickType_t period = pdMS_TO_TICKS(10);
  TickType_t lastWakeTime = xTaskGetTickCount();
  const int64_t startTimeUs = esp_timer_get_time();

  uint8_t raw[6];
  char    txBuf[80];

  while (true) {
    if (!sensorOnline) {
      vTaskDelay(pdMS_TO_TICKS(2000));
      if (detect_adxl_address(true) && configure_adxl()) {
        sensorOnline = true;
        Serial.println("[ADXL] Configuration OK with FIFO Stream Mode.");
        lastWakeTime = xTaskGetTickCount();
      }
      continue;
    }

    uint8_t fifoStatus = 0;
    if (adxl_read(REG_FIFO_STATUS, &fifoStatus, 1)) {
      uint8_t samplesAvailable = fifoStatus & 0x3F;
      bool overflow = (fifoStatus & 0x80) != 0;

      if (overflow) {
        fifoOverflows++;
        Serial.println("[WARN] FIFO Overflow! Samples lost.");
      }

      for (uint8_t i = 0; i < samplesAvailable; i++) {
        if (adxl_read(REG_DATAX0, raw, 6)) {
          int16_t rawX = (int16_t)((uint16_t)raw[0] | ((uint16_t)raw[1] << 8));
          int16_t rawY = (int16_t)((uint16_t)raw[2] | ((uint16_t)raw[3] << 8));
          int16_t rawZ = (int16_t)((uint16_t)raw[4] | ((uint16_t)raw[5] << 8));

          float ax = rawX * ADXL345_SCALE_MS2 * X_Scaling_Factor;
          float ay = rawY * ADXL345_SCALE_MS2 * Y_Scaling_Factor;
          float az = rawZ * ADXL345_SCALE_MS2 * Z_Scaling_Factor;
          float timeStamp = (float)(esp_timer_get_time() - startTimeUs) / 1000000.0f;

          // Format: time, packetId, ax, ay, az
          int len = snprintf(txBuf, sizeof(txBuf), "%.4f,%lu,%.6f,%.6f,%.6f\n",
                             timeStamp, packetId, ax, ay, az);
          ReceiverUART.write((uint8_t *)txBuf, len);

          // Real-time High-Pass Filter on acceleration (removes static DC bias & gravity)
          float ax_hp = HPF_ALPHA * (prev_ax_hp + ax - prev_ax_raw);
          float ay_hp = HPF_ALPHA * (prev_ay_hp + ay - prev_ay_raw);
          float az_hp = HPF_ALPHA * (prev_az_hp + az - prev_az_raw);

          prev_ax_raw = ax;
          prev_ay_raw = ay;
          prev_az_raw = az;

          prev_ax_hp = ax_hp;
          prev_ay_hp = ay_hp;
          prev_az_hp = az_hp;

          // Velocity integration with leaky damping
          vel_x = HPF_ALPHA * (vel_x + ax_hp * DT);
          vel_y = HPF_ALPHA * (vel_y + ay_hp * DT);
          vel_z = HPF_ALPHA * (vel_z + az_hp * DT);

          // Displacement integration with leaky damping
          disp_x = HPF_ALPHA * (disp_x + vel_x * DT);
          disp_y = HPF_ALPHA * (disp_y + vel_y * DT);
          disp_z = HPF_ALPHA * (disp_z + vel_z * DT);

          // Convert displacement to mm
          float disp_x_mm = disp_x * 1000.0f;
          float disp_y_mm = disp_y * 1000.0f;
          float disp_z_mm = disp_z * 1000.0f;

          // Track min/max over the 1-second interval
          if (disp_x_mm < win_disp_x_min) win_disp_x_min = disp_x_mm;
          if (disp_x_mm > win_disp_x_max) win_disp_x_max = disp_x_mm;
          if (disp_y_mm < win_disp_y_min) win_disp_y_min = disp_y_mm;
          if (disp_y_mm > win_disp_y_max) win_disp_y_max = disp_y_mm;
          if (disp_z_mm < win_disp_z_min) win_disp_z_min = disp_z_mm;
          if (disp_z_mm > win_disp_z_max) win_disp_z_max = disp_z_mm;

          packetId++;
          totalSamples++;

          if (totalSamples % 800 == 0) {
            float p2p_x = win_disp_x_max - win_disp_x_min;
            float p2p_y = win_disp_y_max - win_disp_y_min;
            float p2p_z = win_disp_z_max - win_disp_z_min;

            Serial.printf("[LIVE] t=%.3fs Pkt=%lu | Accel (m/s²): Ax=%+7.4f Ay=%+7.4f Az=%+7.4f | Disp (mm): Dx=%+7.4f Dy=%+7.4f Dz=%+7.4f (P2P: [%.4f, %.4f, %.4f] mm) | Errs=%lu Ovf=%lu\n",
                          timeStamp, packetId,
                          ax, ay, az,
                          disp_x_mm, disp_y_mm, disp_z_mm,
                          p2p_x, p2p_y, p2p_z,
                          totalReadErrors, fifoOverflows);

            win_disp_x_min = win_disp_x_max = disp_x_mm;
            win_disp_y_min = win_disp_y_max = disp_y_mm;
            win_disp_z_min = win_disp_z_max = disp_z_mm;
          }
        } else {
          totalReadErrors++;
        }
      }
    } else {
      totalReadErrors++;
      if (totalReadErrors % 50 == 0) sensorOnline = false;
    }
    
    vTaskDelayUntil(&lastWakeTime, period);
  }
}

void setup() {
  Serial.begin(115200);
  delay(800);

  Serial.println("\n\n========================================");
  Serial.println("  esp32_s3_sender  —  FIFO ENABLED");
  Serial.println("========================================");

  pinMode(ADXL_CS_PIN, OUTPUT); digitalWrite(ADXL_CS_PIN, HIGH);
  pinMode(ADXL_ADDR_PIN, OUTPUT); digitalWrite(ADXL_ADDR_PIN, LOW);
  delay(10);

  Wire.begin(I2C_SDA_PIN, I2C_SCL_PIN);
  Wire.setClock(100000);
  Wire.setTimeOut(50);

  sensorOnline = detect_adxl_address(true);
  if (sensorOnline) {
    if (configure_adxl()) {
      Serial.println("[ADXL] Configuration OK with FIFO Stream Mode.");
    } else {
      Serial.println("[ADXL ERROR] Found sensor, but configure_adxl() failed!");
      sensorOnline = false;
    }
  } else {
    Serial.println("[ADXL WARN] Sensor not detected at boot — retrying every 2s...");
  }

  // Large TX buffer to prevent bottlenecking during FIFO bursting
  ReceiverUART.setTxBufferSize(2048);
  ReceiverUART.begin(460800, SERIAL_8N1, UART_RX_PIN, UART_TX_PIN);
  
  Serial.println("Sender ready. Streaming at 800Hz with FIFO enabled.");
  xTaskCreatePinnedToCore(samplingTask, "Sampling", 4096, NULL, 2, NULL, 1);
}

void loop() { vTaskDelay(1000); }
