# MQTT to Firebase Bridge Service

Receives IoT sensor data via MQTT and stores in Firebase with intelligent batching.
Sends push notifications via FCM when alarms are triggered.

## Setup

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Add Firebase credentials:**
   - Download `firebase-credentials.json` from Firebase Console
   - Place it in this directory

3. **Configure environment:**
   ```bash
   cp .env.example .env
   # Edit .env with your Firebase details
   ```

4. **Run the service:**
   ```bash
   python mqtt_firebase_bridge.py
   ```

## Running as Background Service

### Using screen:
```bash
screen -S mqtt-bridge
python mqtt_firebase_bridge.py
# Press Ctrl+A then D to detach
# Reattach with: screen -r mqtt-bridge
```

### Using systemd (production):
```bash
sudo cp mqtt-firebase-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable mqtt-firebase-bridge
sudo systemctl start mqtt-firebase-bridge
sudo systemctl status mqtt-firebase-bridge
```

## Architecture

```
Pico W → MQTT Broker → Bridge Service → Firebase → Android App
                             ↓
                        FCM Notifications
```
