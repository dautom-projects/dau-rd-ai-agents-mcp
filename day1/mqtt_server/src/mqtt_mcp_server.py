#!/usr/bin/env python3
"""
MQTT MCP Server - UNS (Unified Namespace) Interface

This MCP server connects to an MQTT broker and exposes UNS data to Claude Desktop
through tools for reading and writing MQTT topics.

Architecture:
    - On connect: Subscribe to all topics (#) and cache values in a JSON file
    - On message: Update the cache file with the latest value for each topic
    - Cache persists across reconnections for stability
    - Tools read from the cache file for instant responses

Tools:
    - list_uns_topics: List all cached topics and their values
    - get_topic_value: Get the cached value for a specific topic
    - search_topics: Find topics matching a pattern or keyword
    - publish_message: Publish a message to a specific topic
"""

import asyncio
import json
import logging
import os
import ssl
import sys
import time
import uuid
from pathlib import Path
from typing import Any
import fnmatch
import re
import threading

import paho.mqtt.client as mqtt
from paho.mqtt.reasoncodes import ReasonCode
from dotenv import load_dotenv
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import Tool, TextContent

# Configure logging to stderr (stdout reserved for MCP protocol)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("mqtt-mcp-server")

# Load environment variables from .env file (two directories up from src/)
env_path = Path(__file__).parent.parent.parent.parent / ".env"
load_dotenv(env_path)
logger.info(f"Loading environment from: {env_path}")

# MQTT Configuration
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")

# Generate unique client ID to prevent collisions
# Use base from env + unique suffix to allow multiple instances
_base_client_id = os.getenv("MQTT_CLIENT_ID", "mcp-mqtt")
MQTT_CLIENT_ID = f"{_base_client_id}-{uuid.uuid4().hex[:8]}"

# Cache file configuration
CACHE_FILE = Path(__file__).parent / "mqtt_cache.json"


class MQTTClientWrapper:
    """
    MQTT client with in-memory cache and periodic disk flush.
    Cache is written to mqtt_cache.json every CACHE_FLUSH_INTERVAL seconds.
    """

    CACHE_FLUSH_INTERVAL = 10  # seconds
   

    def __init__(self):
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=MQTT_CLIENT_ID,
            protocol=mqtt.MQTTv311,
            clean_session=True,
        )

        self.connected = False
        self._reconnect_count = 0

        # ---- CACHE ----
        self._cache_lock = threading.Lock()
        self.cache: dict[str, dict[str, Any]] = {}  # topic -> {value, timestamp}

     
        # ---- MQTT callbacks ----
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

        if MQTT_USERNAME and MQTT_PASSWORD:
            self.client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

        self.client.reconnect_delay_set(min_delay=1, max_delay=120)

        self._init_cache_file()

    # ------------------------------------------------------------------ #
    # Cache I/O
    # ------------------------------------------------------------------ #
    def _init_cache_file(self):
        try:
            if CACHE_FILE.exists():
                try:
                    text = CACHE_FILE.read_text()
                    self.cache = json.loads(text)
                    logger.info(f"Loaded cache with {len(self.cache)} topics")
                except json.JSONDecodeError:
                    logger.warning("Cache file corrupted (invalid JSON), starting empty")
                    self.cache = {}
            else:
                CACHE_FILE.write_text("{}")
                self.cache = {}
                logger.info("Created empty cache file")
        except OSError as e:
            logger.error(f"Failed to initialize cache file: {e}")
            self.cache = {}

    def _flush_cache_to_disk(self):
        with self._cache_lock:
            tmp = CACHE_FILE.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.cache))
            CACHE_FILE.unlink(missing_ok=True)
            tmp.rename(CACHE_FILE)

        logger.debug(f"[CACHE FLUSH] {len(self.cache)} topics written")

    # ------------------------------------------------------------------ #
    # MQTT callbacks
    # ------------------------------------------------------------------ #

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.connected = True
            self._reconnect_count = 0
            logger.info(f"Connected to MQTT broker {MQTT_BROKER}:{MQTT_PORT}")
            self.client.subscribe("unsAv1.0/#", qos=1)
        else:
            logger.error(f"MQTT connection failed: {reason_code}")

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.connected = False
        self._reconnect_count += 1
        logger.warning(f"Disconnected from MQTT broker ({reason_code})")

    def _on_message(self, client, userdata, message):
        payload = message.payload.decode("utf-8", errors="replace")
        now = time.time()

        self.last_msg_time = now

        with self._cache_lock:
            self.cache[message.topic] = {
                "value": payload,
                "timestamp": now,
            }


    # ------------------------------------------------------------------ #
    # Periodic cache writer
    # ------------------------------------------------------------------ #

    def _cache_writer(self):
        while True:
            time.sleep(self.CACHE_FLUSH_INTERVAL)
            self._flush_cache_to_disk()


    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #

    def connect(self):
        if MQTT_PORT == 8883:
            import certifi
            self.client.tls_set(
                ca_certs=certifi.where(),
                cert_reqs=ssl.CERT_REQUIRED,
                tls_version=ssl.PROTOCOL_TLSv1_2,
            )

        self.client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        self.client.loop_start()

        threading.Thread(target=self._cache_writer, daemon=True).start()

    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()

    # ------------------------------------------------------------------ #
    # Read API (from memory, not disk)
    # ------------------------------------------------------------------ #
    def ensure_connected(self) -> bool:
        if not self.connected:
            try:
                self.connect()
                return True
            except Exception:
                return False
        return True

    def get_all_topics(self) -> dict[str, Any]:
        with self._cache_lock:
            return dict(self.cache)

    def get_topic_value(self, topic: str):
        with self._cache_lock:
            return self.cache.get(topic)

    def get_topic_count(self) -> int:
        with self._cache_lock:
            return len(self.cache)
        
    async def publish_message(
        self,
        topic: str,
        payload: str,
        retain: bool = False,
        qos: int = 1,
    ) -> dict[str, Any]:
        """
        Publish a message to a specific MQTT topic.
        """

        # 1. Asegurar conexión
        if not self.ensure_connected():
            raise ConnectionError("Not connected to MQTT broker")

        # 2. Validar QoS
        if qos not in (0, 1, 2):
            raise ValueError("QoS must be 0, 1, or 2")

        # 3. Validar topic
        if not topic or not topic.strip():
            raise ValueError("Topic cannot be empty")

        if "#" in topic or "+" in topic:
            raise ValueError("Cannot publish to wildcard topics (# or +)")

        # 4. Logging (auditoría)
        logger.info(
            f"[PUBLISH] topic='{topic}', qos={qos}, retain={retain}, "
            f"payload='{payload[:100]}{'...' if len(payload) > 100 else ''}'"
        )

        # 5. Publicar
        result = self.client.publish(
            topic=topic,
            payload=payload,
            qos=qos,
            retain=retain,
        )

        # 6. Esperar confirmación si QoS > 0
        if qos > 0:
            result.wait_for_publish(timeout=10)

        # 7. Evaluar resultado
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            return {
                "success": True,
                "topic": topic,
                "payload": payload,
                "retain": retain,
                "qos": qos,
                "message_id": result.mid,
                "timestamp": time.time(),
            }

        return {
            "success": False,
            "topic": topic,
            "error": f"Publish failed with rc={result.rc}",
            "error_code": result.rc,
        }


# Create global MQTT client instance
mqtt_client = MQTTClientWrapper()

# Create MCP server instance
server = Server("mqtt-uns")


@server.list_tools()
async def list_tools() -> list[Tool]:
    """List available MCP tools."""
    return [
        Tool(
            name="list_uns_topics",
            description=(
                "List all topics currently available in the UNS (Unified Namespace) cache. "
                "The cache is continuously updated with live data from the MQTT broker. "
                "Use this to explore what data is available. "
                "Returns topic paths with their current values."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "base_path": {
                        "type": "string",
                        "description": (
                            "Optional filter: only return topics starting with this path prefix. "
                            "Example: 'flexpack/packaging' to see only packaging topics. "
                            "Leave empty or use '#' for all topics."
                        ),
                        "default": "#",
                    },
                },
                "required": [],
            },
        ),
        Tool(
            name="get_topic_value",
            description=(
                "Get the current cached value for a specific MQTT topic. "
                "Returns the latest value received from the broker. "
                "Example topic: 'flexpack/packaging/line1/filler/speed'"
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": (
                            "Full topic path to read, e.g., 'flexpack/packaging/line1/filler/speed'"
                        ),
                    },
                },
                "required": ["topic"],
            },
        ),
        Tool(
            name="search_topics",
            description=(
                "Search cached topics matching a pattern or keyword. "
                "Use this to find topics by name without knowing the exact path. "
                "Supports glob patterns (*, ?) and simple keyword search."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": (
                            "Search pattern or keyword. Can be: "
                            "1) A simple keyword to search in topic names (e.g., 'temperature'), "
                            "2) A glob pattern with wildcards (e.g., '*speed*', 'line1/*'), "
                            "3) An MQTT wildcard pattern (e.g., 'flexpack/+/line1/#')"
                        ),
                    },
                },
                "required": ["pattern"],
            },
        ),
        Tool(
            name="publish_message",
            description=(
                "Publish a message to a specific MQTT topic in the UNS. "
                "Use this to write data back to the Unified Namespace. "
                "Example: publish 'hello from claude' to 'flexpack/test/claude'. "
                "WARNING: This writes to the live MQTT broker - use with caution."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": (
                            "Full topic path to publish to, e.g., 'flexpack/test/claude'. "
                            "Cannot contain wildcards (# or +)."
                        ),
                    },
                    "payload": {
                        "type": "string",
                        "description": (
                            "The message payload to publish. Can be any string value, "
                            "including JSON-formatted data."
                        ),
                    },
                    "retain": {
                        "type": "boolean",
                        "description": (
                            "Whether to retain the message on the broker. Retained messages "
                            "are stored and sent to new subscribers. Default is false."
                        ),
                        "default": False,
                    },
                    "qos": {
                        "type": "integer",
                        "description": (
                            "Quality of Service level: 0 (at most once), 1 (at least once), "
                            "or 2 (exactly once). Default is 1."
                        ),
                        "default": 1,
                        "enum": [0, 1, 2],
                    },
                },
                "required": ["topic", "payload"],
            },
        ),
    ]


@server.call_tool()
async def call_tool(name: str, arguments: dict[str, Any]) -> list[TextContent]:
    """Handle tool calls."""

    if name == "list_uns_topics":
        return await handle_list_uns_topics(arguments)
    elif name == "get_topic_value":
        return await handle_get_topic_value(arguments)
    elif name == "search_topics":
        return await handle_search_topics(arguments)
    elif name == "publish_message":
        return await handle_publish_message(arguments)
    else:
        return [TextContent(type="text", text=f"Unknown tool: {name}")]


async def handle_list_uns_topics(arguments: dict[str, Any]) -> list[TextContent]:
    """
    List all cached topics from the UNS.

    Reads from the cache file which is continuously updated
    with live data from the MQTT broker.
    """
    base_path = arguments.get("base_path", "#")

    try:
        if not mqtt_client.connected:
            return [
                TextContent(
                    type="text",
                    text="Not connected to MQTT broker. Cache may be empty.",
                )
            ]

        all_topics = mqtt_client.get_all_topics()

        if not all_topics:
            return [
                TextContent(
                    type="text",
                    text="No topics in cache. The broker may have no retained messages, "
                    "or the connection was just established (wait a moment for messages to arrive).",
                )
            ]

        # Filter by base_path if specified
        if base_path and base_path != "#":
            filtered_topics = {
                k: v for k, v in all_topics.items()
                if k.startswith(base_path.rstrip('/'))
            }
        else:
            filtered_topics = all_topics

        if not filtered_topics:
            return [
                TextContent(
                    type="text",
                    text=f"No topics found matching prefix '{base_path}'. "
                    f"Total topics in cache: {len(all_topics)}",
                )
            ]

        # Format the results
        result_lines = [f"Found {len(filtered_topics)} topics:\n"]
        for topic_path in sorted(filtered_topics.keys()):
            data = filtered_topics[topic_path]
            value = data.get("value", "")
            # Truncate long values for readability
            if len(value) > 100:
                value = value[:100] + "..."
            result_lines.append(f"  • {topic_path}: {value}")

        return [TextContent(type="text", text="\n".join(result_lines))]

    except Exception as e:
        logger.exception("Error in list_uns_topics")
        return [TextContent(type="text", text=f"Error listing topics: {e}")]


async def handle_get_topic_value(arguments: dict[str, Any]) -> list[TextContent]:
    """
    Get the cached value for a specific topic.

    Reads from the cache file for instant response.
    """
    topic = arguments.get("topic")
    if not topic:
        return [TextContent(type="text", text="Error: 'topic' parameter is required")]

    try:
        if not mqtt_client.connected:
            return [
                TextContent(
                    type="text",
                    text="Not connected to MQTT broker. Cache may be stale.",
                )
            ]

        result = mqtt_client.get_topic_value(topic)

        if result is None:
            # Check if we have any topics to give context
            topic_count = mqtt_client.get_topic_count()
            return [
                TextContent(
                    type="text",
                    text=f"Topic '{topic}' not found in cache. "
                    f"Total topics in cache: {topic_count}. "
                    "The topic may not exist or hasn't published a message yet.",
                )
            ]

        # Format the result
        timestamp = result.get("timestamp", 0)
        age_seconds = time.time() - timestamp if timestamp else 0

        output = [
            f"Topic: {topic}",
            f"Value: {result['value']}",
            f"Last updated: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(timestamp))}",
            f"Age: {age_seconds:.1f} seconds ago",
        ]

        return [TextContent(type="text", text="\n".join(output))]

    except Exception as e:
        logger.exception("Error in get_topic_value")
        return [TextContent(type="text", text=f"Error reading topic: {e}")]


async def handle_search_topics(arguments: dict[str, Any]) -> list[TextContent]:
    """
    Search cached topics matching a pattern or keyword.

    Reads from the cache file and filters by pattern.
    """
    pattern = arguments.get("pattern")
    if not pattern:
        return [TextContent(type="text", text="Error: 'pattern' parameter is required")]

    try:
        if not mqtt_client.connected:
            return [
                TextContent(
                    type="text",
                    text="Not connected to MQTT broker. Cache may be empty.",
                )
            ]

        all_topics = mqtt_client.get_all_topics()

        if not all_topics:
            return [
                TextContent(
                    type="text",
                    text="No topics in cache to search through. "
                    "The broker may have no retained messages.",
                )
            ]

        # Filter topics by pattern
        matching_topics = {}

        # Determine if pattern contains wildcards
        has_wildcards = any(c in pattern for c in ["*", "?", "+", "#"])

        for topic_path, data in all_topics.items():
            matched = False

            if has_wildcards:
                # Handle MQTT wildcards (+ and #)
                if "+" in pattern or "#" in pattern:
                    mqtt_pattern = pattern.replace("+", "[^/]+").replace("#", ".*")
                    if re.match(f"^{mqtt_pattern}$", topic_path):
                        matched = True
                # Handle glob wildcards (* and ?)
                else:
                    if fnmatch.fnmatch(topic_path, f"*{pattern}*"):
                        matched = True
            else:
                # Simple case-insensitive keyword search
                if pattern.lower() in topic_path.lower():
                    matched = True

            if matched:
                matching_topics[topic_path] = data

        if not matching_topics:
            return [
                TextContent(
                    type="text",
                    text=f"No topics found matching pattern '{pattern}'. "
                    f"Searched through {len(all_topics)} cached topics.",
                )
            ]

        # Format the results
        result_lines = [
            f"Found {len(matching_topics)} topics matching '{pattern}':\n"
        ]
        for topic_path in sorted(matching_topics.keys()):
            data = matching_topics[topic_path]
            value = data.get("value", "")
            # Truncate long values for readability
            if len(value) > 100:
                value = value[:100] + "..."
            result_lines.append(f"  • {topic_path}: {value}")

        return [TextContent(type="text", text="\n".join(result_lines))]

    except Exception as e:
        logger.exception("Error in search_topics")
        return [TextContent(type="text", text=f"Error searching topics: {e}")]


async def handle_publish_message(arguments: dict[str, Any]) -> list[TextContent]:
    """
    Publish a message to a specific MQTT topic.

    Validates inputs and publishes the message to the broker.
    All publish operations are logged for safety/auditing.
    """
    topic = arguments.get("topic")
    payload = arguments.get("payload")
    retain = arguments.get("retain", False)
    qos = arguments.get("qos", 1)

    # Validate required parameters
    if not topic:
        return [TextContent(type="text", text="Error: 'topic' parameter is required")]
    if payload is None:
        return [TextContent(type="text", text="Error: 'payload' parameter is required")]

    # Convert payload to string if needed
    if not isinstance(payload, str):
        payload = str(payload)

    try:
        result = await mqtt_client.publish_message(
            topic=topic,
            payload=payload,
            retain=retain,
            qos=qos,
        )

        if result.get("success"):
            # Format success message
            output = [
                "✓ Message published successfully!",
                "",
                f"Topic: {result['topic']}",
                f"Payload: {result['payload']}",
                f"Retain: {result['retain']}",
                f"QoS: {result['qos']}",
                f"Message ID: {result['message_id']}",
                f"Timestamp: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(result['timestamp']))}",
            ]
            return [TextContent(type="text", text="\n".join(output))]
        else:
            # Format error message
            return [
                TextContent(
                    type="text",
                    text=f"✗ Publish failed: {result.get('error', 'Unknown error')}",
                )
            ]

    except ValueError as e:
        return [TextContent(type="text", text=f"Validation error: {e}")]
    except ConnectionError as e:
        return [TextContent(type="text", text=f"Connection error: {e}")]
    except Exception as e:
        logger.exception("Error in publish_message")
        return [TextContent(type="text", text=f"Error publishing message: {e}")]


async def main():
    logger.info("Starting MQTT MCP Server...")
    logger.info(f"MQTT Broker: {MQTT_BROKER}:{MQTT_PORT}")
    logger.info(f"Client ID: {MQTT_CLIENT_ID}")
    logger.info(f"Cache file: {CACHE_FILE}")

    mqtt_client.connect()

    try:
        async with stdio_server() as (read_stream, write_stream):
            logger.info("MCP server running with stdio transport")
            await server.run(
                read_stream,
                write_stream,
                server.create_initialization_options(),
            )
    finally:
        # Fuerza último flush antes de salir
        mqtt_client._flush_cache_to_disk()
        mqtt_client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
