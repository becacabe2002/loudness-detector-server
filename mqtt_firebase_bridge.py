#!/usr/bin/env python3
"""
MQTT to Firebase Bridge Service
Receives IoT sensor data via MQTT and stores in Firebase
Sends push notifications via FCM when alarms are triggered
"""

import json
import time
import logging
import os
from typing import Optional
from dotenv import load_dotenv

import paho.mqtt.client as mqtt
import firebase_admin
from firebase_admin import credentials, db, messaging

# Load environment variables
load_dotenv()

# Firebase
FIREBASE_DATABASE_URL = os.getenv('FIREBASE_DATABASE_URL')
FIREBASE_CREDENTIALS_PATH = 'firebase-credentials.json'

# MQTT
MQTT_BROKER = os.getenv('MQTT_BROKER', 'test.mosquitto.org')
MQTT_PORT = int(os.getenv('MQTT_PORT', 1883))
MQTT_TOPIC_ALERT = os.getenv('MQTT_TOPIC_ALERT', 'library/+/alert')
MQTT_TOPIC_STATUS = os.getenv('MQTT_TOPIC_STATUS', 'library/+/status')
MQTT_TOPIC_COMMAND = os.getenv('MQTT_TOPIC_COMMAND', 'library/+/command')

# Keep only last 10 messages per device
MAX_MESSAGES_PER_DEVICE = 10

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Firebase app
firebase_app = None

# MQTT client (global to allow Firebase listener to publish)
mqtt_client = None

# Statistics
stats = {
    'mqtt_messages_received': 0,
    'firebase_writes': 0,
    'fcm_notifications_sent': 0,
    'errors': 0
}


def init_firebase():
    """Initialize Firebase Admin SDK"""
    global firebase_app
    
    try:
        if not os.path.exists(FIREBASE_CREDENTIALS_PATH):
            logger.error(f"Firebase credentials file not found: {FIREBASE_CREDENTIALS_PATH}")
            logger.error("Please download from Firebase Console -> Project Settings -> Service Accounts")
            raise FileNotFoundError(f"Missing {FIREBASE_CREDENTIALS_PATH}")
        
        cred = credentials.Certificate(FIREBASE_CREDENTIALS_PATH)
        firebase_app = firebase_admin.initialize_app(cred, {
            'databaseURL': FIREBASE_DATABASE_URL
        })
        logger.info("Firebase initialized successfully")
        logger.info(f"Database URL: {FIREBASE_DATABASE_URL}")
        
    except Exception as e:
        logger.error(f"Failed to initialize Firebase: {e}")
        raise


def send_fcm_notification(device_id: str, data: dict) -> bool:
    """Send FCM push notification to user"""
    try:
        # Get device owner's FCM token from Firebase
        user_ref = db.reference(f'devices/{device_id}/owner')
        owner_id = user_ref.get()
        
        if not owner_id:
            logger.warning(f"No owner found for device {device_id}")
            return False
        
        token_ref = db.reference(f'users/{owner_id}/fcmToken')
        fcm_token = token_ref.get()
        
        if not fcm_token:
            logger.warning(f"No FCM token found for user {owner_id}")
            return False
        
        # Build FCM message using Firebase Admin SDK
        message = messaging.Message(
            notification=messaging.Notification(
                title="Speech Detected!",
                body=f"Security system detected speech (RMS: {data.get('rms', 'N/A')})"
            ),
            data={
                "device_id": device_id,
                "label": str(data.get('label', '')),
                "rms": str(data.get('rms', 0)),
                "zcr": str(data.get('zcr', 0)),
                "timestamp": str(data.get('timestamp', int(time.time() * 1000))),
                "type": "alarm"
            },
            android=messaging.AndroidConfig(
                priority='high',
                notification=messaging.AndroidNotification(
                    channel_id='alarm_channel',
                    sound='default',
                    color='#FF0000'
                )
            ),
            token=fcm_token
        )
        
        # Send notification
        response = messaging.send(message)
        logger.info(f"FCM notification sent for device {device_id}: {response}")
        stats['fcm_notifications_sent'] += 1
        return True
            
    except Exception as e:
        logger.error(f"Failed to send FCM notification: {e}")
        stats['errors'] += 1
        return False


def cleanup_old_messages(device_id: str):
    """Keep only last 10 messages for a device"""
    try:
        messages_ref = db.reference(f'devices/{device_id}/messages')
        snapshot = messages_ref.order_by_key().get()
        
        if not snapshot:
            return
        
        messages = list(snapshot.keys())
        if len(messages) > MAX_MESSAGES_PER_DEVICE:
            # Remove oldest messages
            to_remove = messages[:len(messages) - MAX_MESSAGES_PER_DEVICE]
            for key in to_remove:
                messages_ref.child(key).delete()
            logger.info(f"Cleaned up {len(to_remove)} old messages for {device_id}")
    except Exception as e:
        logger.error(f"Cleanup error for {device_id}: {e}")


def extract_device_id(topic: str) -> Optional[str]:
    """Extract device ID from MQTT topic (library/{device_id}/...)"""
    parts = topic.split('/')
    try:
        if len(parts) >= 2:
            return parts[1]
    except (ValueError, IndexError):
        pass
    return None


def handle_alert(device_id: str, data: dict):
    """Handle alert message from Pico W (alarm triggered)"""
    try:
        data['timestamp'] = int(time.time() * 1000)
        data['device_id'] = device_id
        
        # Store in last 10 messages
        messages_ref = db.reference(f'devices/{device_id}/messages')
        messages_ref.push(data)
        cleanup_old_messages(device_id)
        
        # Update device last seen
        device_ref = db.reference(f'devices/{device_id}/lastSeen')
        device_ref.set(data['timestamp'])
        
        # Send FCM notification for alarm
        logger.warning(f"ALARM triggered for device {device_id}")
        send_fcm_notification(device_id, data)
        
        stats['firebase_writes'] += 1
        
    except Exception as e:
        logger.error(f"Error handling alert: {e}")
        stats['errors'] += 1


def handle_status(device_id: str, data: dict):
    """Handle status message from Pico W (regular updates + calibration results)"""
    try:
        data['timestamp'] = int(time.time() * 1000)
        
        # Update device status (current state)
        status_ref = db.reference(f'devices/{device_id}/status')
        status_ref.set(data)
        
        # Update device last seen
        device_ref = db.reference(f'devices/{device_id}/lastSeen')
        device_ref.set(data['timestamp'])
        
        # If it's a calibration result, also add to messages
        if data.get('type') == 'calibration':
            messages_ref = db.reference(f'devices/{device_id}/messages')
            messages_ref.push(data)
            cleanup_old_messages(device_id)
        
        stats['firebase_writes'] += 1
        
    except Exception as e:
        logger.error(f"Error handling status: {e}")
        stats['errors'] += 1


# MQTT CALLBACKS
def on_connect(client, userdata, flags, rc):
    """Called when connected to MQTT broker"""
    if rc == 0:
        logger.info(f"Connected to MQTT broker: {MQTT_BROKER}:{MQTT_PORT}")
        
        # Subscribe to all topics
        topics = [MQTT_TOPIC_ALERT, MQTT_TOPIC_STATUS, MQTT_TOPIC_COMMAND]
        for topic in topics:
            client.subscribe(topic)
            logger.info(f"Subscribed to: {topic}")
    else:
        logger.error(f"Failed to connect to MQTT broker. Code: {rc}")


def on_disconnect(client, userdata, rc):
    """Called when disconnected from MQTT broker"""
    if rc != 0:
        logger.warning(f"Unexpected disconnect. Code: {rc}. Reconnecting...")


def on_message(client, userdata, msg):
    """Called when message received from MQTT"""
    topic = msg.topic
    
    try:
        # Parse payload
        payload_str = msg.payload.decode('utf-8')
        data = json.loads(payload_str)
        
        # Extract device ID
        device_id = extract_device_id(topic)
        if not device_id:
            logger.warning(f"Could not extract device_id from topic: {topic}")
            return
        
        stats['mqtt_messages_received'] += 1
        
        # Route to appropriate handler based on topic
        if '/alert' in topic:
            handle_alert(device_id, data)
        elif '/status' in topic:
            handle_status(device_id, data)
        elif '/command' in topic:
            logger.info(f"Command received from MQTT for {device_id}: {data}")
        
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON: {e}")
        stats['errors'] += 1
    except Exception as e:
        logger.error(f"Error processing message: {e}")
        stats['errors'] += 1


def setup_firebase_command_listeners():
    """Listen for calibration commands from Firebase and forward to MQTT"""
    def on_command(event):
        try:
            if event.data is None:
                return
            
            device_id = event.path.split('/')[1]  # Extract from path: /library/device001/command
            command_data = event.data
            
            logger.info(f"Firebase command for {device_id}: {command_data}")
            
            # Publish command to MQTT
            if mqtt_client and mqtt_client.is_connected():
                topic = f"library/{device_id}/command"
                payload = json.dumps(command_data)
                mqtt_client.publish(topic, payload, qos=1)
                logger.info(f"Published command to MQTT topic {topic}: {payload}")
            else:
                logger.error(f"MQTT client not connected, cannot forward command to {device_id}")
                
        except Exception as e:
            logger.error(f"Error handling Firebase command: {e}")
    
    # Listen to all device commands
    commands_ref = db.reference('library')
    commands_ref.listen(on_command)
    logger.info("Listening for Firebase commands at library/+/command")


def main():
    """Main entry point"""
    global mqtt_client
    
    logger.info("MQTT to Firebase Bridge Service")
    
    # Validate configuration
    if not FIREBASE_DATABASE_URL:
        logger.error("FIREBASE_DATABASE_URL not set in .env file")
        return
    
    # Initialize Firebase
    init_firebase()
    
    # Setup Firebase command listeners
    setup_firebase_command_listeners()
    
    # Create MQTT client
    mqtt_client = mqtt.Client()
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    
    # Connect to MQTT broker
    logger.info(f"Connecting to MQTT broker: {MQTT_BROKER}:{MQTT_PORT}")
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
    
    logger.info("Bridge service running. Press Ctrl+C to stop.")
    
    # Start MQTT loop
    try:
        mqtt_client.loop_forever()
    except KeyboardInterrupt:
        logger.info("\nShutting down bridge service...")
        mqtt_client.disconnect()
        logger.info("Goodbye!")


if __name__ == "__main__":
    main()
