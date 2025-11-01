"""
Network utility functions for socket programming.
Includes helpers for sending and receiving data with prefixed lengths.
"""

import socket
import json
import struct
import logging
from config import ENCODING, BUFFER_SIZE

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def send_tcp_message(sock: socket.socket, message_type: str, payload: dict):
    """
    Sends a JSON-serialized message over TCP with a 4-byte length prefix.

    Args:
        sock: The TCP socket to send data through.
        message_type: A string indicating the type of message (e.g., 'chat', 'join', 'file_info').
        payload: A dictionary containing the message data.
    """
    try:
        data = {
            'type': message_type,
            'payload': payload
        }
        json_data = json.dumps(data).encode(ENCODING)
        message_length = struct.pack('>I', len(json_data))  # Pack length as 4-byte unsigned int

        sock.sendall(message_length + json_data)

    except (socket.error, struct.error, json.JSONDecodeError) as e:
        logging.error(f"Error sending TCP message: {e}")
    except Exception as e:
        logging.error(f"An unexpected error occurred in send_tcp_message: {e}")


def receive_tcp_message(sock: socket.socket) -> dict | None:
    """
    Receives a 4-byte length-prefixed TCP message and decodes it from JSON.

    Args:
        sock: The TCP socket to receive data from.

    Returns:
        A dictionary containing the message data, or None if an error occurs
        or the connection is closed.
    """
    try:
        # Read the 4-byte length prefix
        raw_msg_len = sock.recv(4)
        if not raw_msg_len:
            logging.info("Connection closed by peer (no length).")
            return None  # Connection closed

        if len(raw_msg_len) < 4:
            logging.warning("Incomplete message length received.")
            return None

        msg_len = struct.unpack('>I', raw_msg_len)[0]

        # Read the full message data
        data = b''
        while len(data) < msg_len:
            packet = sock.recv(min(msg_len - len(data), BUFFER_SIZE))
            if not packet:
                logging.warning("Connection closed before full message received.")
                return None  # Connection closed unexpectedly
            data += packet

        # Decode and return
        json_data = json.loads(data.decode(ENCODING))
        return json_data

    except (socket.error, struct.error, json.JSONDecodeError) as e:
        logging.error(f"Error receiving TCP message: {e}")
        return None
    except Exception as e:
        logging.error(f"An unexpected error occurred in receive_tcp_message: {e}")
        return None