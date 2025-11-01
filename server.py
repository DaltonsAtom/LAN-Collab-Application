"""
Main server application for the LAN Collaboration Suite.
Handles client connections, data broadcasting, and session management.

Phase 6 Screen Share:
- Added 'current_presenter' state and lock.
- Handles 'start_share_request', 'screen_frame', 'stop_share' TCP messages.
- Broadcasts 'presenter_started', 'screen_frame', 'presenter_stopped'.
- Releases presenter lock on disconnect.
"""

import socket
import threading
import logging
import datetime
import os
import json
import sys
import struct
from config import (SERVER_HOST, TCP_PORT, UDP_PORT, BUFFER_SIZE,
                    UDP_CHUNK_SIZE, SERVER_UPLOADS_DIR, FILE_CHUNK_SIZE,
                    NETWORK_TIMEOUT, ENCODING)
import network_utils

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - [SERVER] - %(levelname)s - %(message)s')

# --- Packet Types ---
AUDIO_PACKET_TYPE = b'\x01'
VIDEO_PACKET_TYPE = b'\x02'

class Server:
    def __init__(self, host, tcp_port, udp_port):
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port

        self.tcp_socket = None
        self.udp_socket = None

        self.clients = {}
        self.lock = threading.Lock() # For clients dict

        self.uploads_dir = SERVER_UPLOADS_DIR
        self.metadata_file = os.path.join(self.uploads_dir, "uploads_metadata.json")
        self.shared_files = []
        self.metadata_lock = threading.Lock() # For shared_files list

        # --- Phase 6: Screen Share State ---
        self.current_presenter = None
        self.presenter_lock = threading.Lock()
        # --- End Phase 6 ---

        try:
            os.makedirs(self.uploads_dir, exist_ok=True)
            logging.info(f"Upload directory ensured at: {self.uploads_dir}")
        except OSError as e:
            logging.critical(f"Could not create uploads directory: {e}")
            sys.exit(1)

        self.load_metadata()

    # ... load_metadata, save_metadata, start, stop, accept_tcp_connections ...
    # (These methods remain unchanged from Phase 5)
    def load_metadata(self):
        """Loads the file list from the JSON metadata file on start."""
        with self.metadata_lock:
            try:
                if os.path.exists(self.metadata_file):
                    with open(self.metadata_file, 'r') as f:
                        self.shared_files = json.load(f)
                        logging.info(f"Loaded {len(self.shared_files)} file records from metadata.")
                else:
                    logging.info("No metadata file found. Starting with an empty file list.")
                    self.shared_files = []
            except (json.JSONDecodeError, IOError) as e:
                logging.warning(f"Metadata file corrupt or unreadable: {e}. Starting fresh.")
                self.shared_files = []

    def save_metadata(self):
        """Saves the current in-memory file list to the JSON file."""
        with self.metadata_lock:
            try:
                with open(self.metadata_file, 'w') as f:
                    json.dump(self.shared_files, f, indent=4)
            except IOError as e:
                logging.error(f"Could not save metadata to file: {e}")

    def start(self):
        """Starts the TCP and UDP listeners."""
        try:
            self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.tcp_socket.bind((self.host, self.tcp_port))
            self.tcp_socket.listen(5)
            logging.info(f"TCP Server listening on {self.host}:{self.tcp_port}")

            tcp_thread = threading.Thread(target=self.accept_tcp_connections, daemon=True)
            tcp_thread.start()

            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.bind((self.host, self.udp_port))
            logging.info(f"UDP Server listening on {self.host}:{self.udp_port}")

            udp_thread = threading.Thread(target=self.listen_udp, daemon=True)
            udp_thread.start()

        except socket.error as e:
            logging.critical(f"Failed to start server: {e}")
            self.stop()
        except Exception as e:
            logging.critical(f"An unexpected error occurred during startup: {e}")
            self.stop()

    def stop(self):
        """Stops the server and closes all sockets."""
        logging.info("Shutting down server...")
        with self.lock:
            for username, client_data in self.clients.items():
                try:
                    client_data['tcp_sock'].close()
                except socket.error:
                    pass
            self.clients.clear()

        if self.tcp_socket:
            self.tcp_socket.close()
        if self.udp_socket:
            self.udp_socket.close()
        logging.info("Server shut down.")

    def accept_tcp_connections(self):
        """Accepts new client connections on the TCP socket."""
        try:
            while True:
                client_sock, client_address = self.tcp_socket.accept()
                logging.info(f"Accepted TCP connection from {client_address}")

                client_thread = threading.Thread(target=self.handle_client, args=(client_sock, client_address), daemon=True)
                client_thread.start()
        except socket.error as e:
            if self.tcp_socket.fileno() != -1:
                logging.error(f"Error accepting connections: {e}")
        except Exception as e:
            logging.error(f"An unexpected error occurred in accept_tcp_connections: {e}")

    # ... handle_upload_thread, handle_download_thread ...
    # (These methods remain unchanged from Phase 5)
    def handle_upload_thread(self, username, client_sock, filename, size):
        """
        Runs in a new thread. Creates a temporary socket to
        receive a single file from a client.
        """
        file_sock = None
        conn = None
        try:
            file_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            file_sock.bind((self.host, 0))
            _, port = file_sock.getsockname()
            file_sock.listen(1)

            payload = {'filename': filename, 'port': port}
            network_utils.send_tcp_message(client_sock, 'file_upload_ready', payload)

            file_sock.settimeout(NETWORK_TIMEOUT * 2)
            conn, _ = file_sock.accept()
            conn.settimeout(NETWORK_TIMEOUT)

            filepath = os.path.join(self.uploads_dir, filename)
            total_received = 0
            with open(filepath, 'wb') as f:
                while total_received < size:
                    chunk = conn.recv(FILE_CHUNK_SIZE)
                    if not chunk:
                        break
                    f.write(chunk)
                    total_received += len(chunk)

            if total_received == size:
                logging.info(f"File '{filename}' ({(size/1024):.2f} KB) uploaded by {username}.")
                broadcast_payload = {
                    'filename': filename,
                    'size': size,
                    'uploader': username
                }

                with self.metadata_lock:
                    found = False
                    for i, f in enumerate(self.shared_files):
                        if f['filename'] == filename:
                            self.shared_files[i] = broadcast_payload
                            found = True
                            break
                    if not found:
                        self.shared_files.append(broadcast_payload)
                self.save_metadata()

                self.broadcast_message('file_available', broadcast_payload)
            else:
                logging.warning(f"File upload failed for {filename}. Expected {size} got {total_received}")
                if os.path.exists(filepath):
                    os.remove(filepath)

        except socket.timeout:
            logging.warning(f"File upload timed out for {username} - {filename}")
        except socket.error as e:
            logging.error(f"File upload socket error for {username}: {e}")
        except Exception as e:
            logging.error(f"Error in handle_upload_thread: {e}")
        finally:
            if conn:
                conn.close()
            if file_sock:
                file_sock.close()

    def handle_download_thread(self, username, client_sock, filename):
        """
        Runs in a new thread. Creates a temporary socket to
        send a single file to a client.
        """
        file_sock = None
        conn = None
        filepath = os.path.join(self.uploads_dir, filename)

        try:
            if not os.path.exists(filepath):
                logging.warning(f"File not found for download: {filename}")
                payload = {'message': f"File '{filename}' not found on server."}
                network_utils.send_tcp_message(client_sock, 'file_error', payload)
                return

            file_size = os.path.getsize(filepath)

            file_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            file_sock.bind((self.host, 0))
            _, port = file_sock.getsockname()
            file_sock.listen(1)

            payload = {'filename': filename, 'size': file_size, 'port': port}
            network_utils.send_tcp_message(client_sock, 'file_download_ready', payload)

            file_sock.settimeout(NETWORK_TIMEOUT * 2)
            conn, _ = file_sock.accept()
            conn.settimeout(NETWORK_TIMEOUT)

            with open(filepath, 'rb') as f:
                while True:
                    chunk = f.read(FILE_CHUNK_SIZE)
                    if not chunk:
                        break
                    conn.sendall(chunk)

            logging.info(f"File '{filename}' downloaded by {username}.")

        except socket.timeout:
            logging.warning(f"File download timed out for {username} - {filename}")
        except socket.error as e:
            logging.error(f"File download socket error for {username}: {e}")
        except Exception as e:
            logging.error(f"Error in handle_download_thread: {e}")
        finally:
            if conn:
                conn.close()
            if file_sock:
                file_sock.close()

    def handle_client(self, client_sock: socket.socket, address: tuple):
        """
        Handles all TCP communication for a single client.
        Manages join, message, and leave events.
        """
        username = None
        try:
            join_message = network_utils.receive_tcp_message(client_sock)

            if join_message and join_message['type'] == 'join':
                username = join_message['payload']['username']
                udp_port = join_message['payload']['udp_port']

                current_user_list = []
                with self.lock:
                    if username in self.clients:
                        network_utils.send_tcp_message(client_sock, 'join_error', {'message': 'Username already taken.'})
                        client_sock.close()
                        return

                    current_user_list = list(self.clients.keys())

                    self.clients[username] = {
                        'tcp_sock': client_sock,
                        'address': address,
                        'udp_addr': (address[0], udp_port)
                    }

                network_utils.send_tcp_message(client_sock, 'user_list', {'users': current_user_list})

                with self.metadata_lock:
                    file_list_payload = list(self.shared_files)

                network_utils.send_tcp_message(client_sock, 'file_list', {'files': file_list_payload})
                logging.info(f"Sent full file list ({len(file_list_payload)} files) to {username}.")

                network_utils.send_tcp_message(client_sock, 'join_success', {'message': f'Welcome, {username}!'})

                self.broadcast_message('user_joined', {'username': username}, exclude_user=username)
                logging.info(f"User '{username}' joined from {address} (UDP: {self.clients[username]['udp_addr']})")

                while True:
                    message = network_utils.receive_tcp_message(client_sock)
                    if message is None:
                        break

                    msg_type = message['type']
                    payload = message['payload']

                    if msg_type == 'chat':
                        text = payload['text']
                        timestamp = datetime.datetime.now().strftime('%H:%M:%S')
                        logging.info(f"[CHAT] [{timestamp}] {username}: {text}")
                        broadcast_payload = {
                            'username': username,
                            'text': text,
                            'timestamp': timestamp
                        }
                        self.broadcast_message('chat', broadcast_payload, exclude_user=None)

                    elif msg_type == 'file_upload_request':
                        filename = os.path.basename(payload['filename'])
                        size = payload['size']
                        logging.info(f"Received file upload request for {filename} from {username}")

                        threading.Thread(
                            target=self.handle_upload_thread,
                            args=(username, client_sock, filename, size),
                            daemon=True
                        ).start()

                    elif msg_type == 'file_download_request':
                        filename = os.path.basename(payload['filename'])
                        logging.info(f"Received file download request for {filename} from {username}")

                        threading.Thread(
                            target=self.handle_download_thread,
                            args=(username, client_sock, filename),
                            daemon=True
                        ).start()

                    elif msg_type == 'video_stopped':
                        logging.info(f"User {username} stopped video.")
                        self.broadcast_message('user_video_stopped', {'username': username}, exclude_user=username)

                    # --- START Screen Share Handlers ---
                    elif msg_type == 'start_share_request':
                        with self.presenter_lock:
                            if self.current_presenter is None:
                                self.current_presenter = username
                                logging.info(f"{username} started screen sharing.")
                                network_utils.send_tcp_message(client_sock, 'share_accepted', {'presenter': username})
                                self.broadcast_message('presenter_started', {'presenter': username}, exclude_user=username)
                            else:
                                msg = f"Cannot start sharing, {self.current_presenter} is already presenting."
                                network_utils.send_tcp_message(client_sock, 'share_rejected', {'message': msg})

                    elif msg_type == 'screen_frame':
                        with self.presenter_lock:
                            if self.current_presenter == username:
                                # Broadcast the frame (already base64 encoded by client)
                                self.broadcast_message('screen_frame', {'frame': payload['frame']}, exclude_user=username)
                            else:
                                logging.warning(f"Received screen frame from {username} but {self.current_presenter} is presenter.")

                    elif msg_type == 'stop_share':
                        with self.presenter_lock:
                            if self.current_presenter == username:
                                self.current_presenter = None
                                logging.info(f"{username} stopped screen sharing.")
                                self.broadcast_message('presenter_stopped', {}, exclude_user=username)
                            else:
                                logging.warning(f"{username} tried to stop sharing, but wasn't the presenter.")
                    # --- END Screen Share Handlers ---

            else:
                logging.warning(f"Invalid first message from {address}. Disconnecting.")
                client_sock.close()

        except (socket.error, ConnectionResetError) as e:
            logging.info(f"Connection error with {username or address}: {e}")
        except Exception as e:
            logging.error(f"An unexpected error occurred with client {username or address}: {e}")
        finally:
            # --- Release presenter lock if presenter disconnects ---
            with self.presenter_lock:
                if self.current_presenter == username:
                    logging.info(f"Presenter {username} disconnected, releasing lock.")
                    self.current_presenter = None
                    self.broadcast_message('presenter_stopped', {}) # Notify others
            # --- End Release Lock ---
            if username and username in self.clients:
                self.remove_client(username)

    def remove_client(self, username: str):
        """Removes a client from the active list and notifies others."""
        with self.lock:
            if username in self.clients:
                try:
                    self.clients[username]['tcp_sock'].close()
                except socket.error:
                    pass
                del self.clients[username]
                logging.info(f"User '{username}' disconnected.")

        self.broadcast_message('user_left', {'username': username}, exclude_user=None)

    def broadcast_message(self, msg_type: str, payload: dict, exclude_user: str = None):
        """Sends a TCP message to all connected clients except the one specified."""
        with self.lock:
            usernames = list(self.clients.keys())

        for uname in usernames:
            if uname == exclude_user:
                continue

            try:
                with self.lock:
                    if uname not in self.clients:
                        continue
                    client_sock = self.clients[uname]['tcp_sock']

                network_utils.send_tcp_message(client_sock, msg_type, payload)
            except (socket.error, KeyError):
                logging.warning(f"Failed to broadcast to {uname}. Cleaning up.")
                if uname in self.clients:
                    self.remove_client(uname)

    # ... listen_udp, broadcast_udp_packet ...
    # (These methods remain unchanged from Phase 5)
    def broadcast_udp_packet(self, data: bytes, exclude_user: str):
        """Broadcasts a UDP packet to all clients except the sender."""
        with self.lock:
            clients_to_send = list(self.clients.items())

        for username, client_data in clients_to_send:
            if username != exclude_user:
                try:
                    self.udp_socket.sendto(data, client_data['udp_addr'])
                except socket.error as e:
                    logging.warning(f"Failed to relay UDP to {username}: {e}")

    def listen_udp(self):
        """Listens for UDP packets and dispatches them."""
        logging.info("UDP listener started.")
        try:
            while True:
                data, addr = self.udp_socket.recvfrom(UDP_CHUNK_SIZE * 2)

                sender_username = None
                with self.lock:
                    for username, client_data in self.clients.items():
                        if client_data['udp_addr'] == addr:
                            sender_username = username
                            break

                if not sender_username:
                    logging.warning(f"Received UDP packet from unknown source: {addr}")
                    continue

                if not data:
                    continue

                packet_type = data[0:1]

                username_bytes = sender_username.encode(ENCODING)
                username_len = struct.pack('B', len(username_bytes))

                if packet_type == AUDIO_PACKET_TYPE:
                    raw_audio = data[1:]
                    packet_to_broadcast = (
                        AUDIO_PACKET_TYPE +
                        username_len +
                        username_bytes +
                        raw_audio
                    )
                    self.broadcast_udp_packet(packet_to_broadcast, exclude_user=sender_username)

                elif packet_type == VIDEO_PACKET_TYPE:
                    raw_video = data[1:]
                    packet_to_broadcast = (
                        VIDEO_PACKET_TYPE +
                        username_len +
                        username_bytes +
                        raw_video
                    )
                    self.broadcast_udp_packet(packet_to_broadcast, exclude_user=sender_username)

        except socket.error as e:
            if self.udp_socket.fileno() != -1:
                logging.error(f"UDP listener socket error: {e}")
        except Exception as e:
            logging.error(f"An unexpected error occurred in listen_udp: {e}")

if __name__ == "__main__":
    server = Server(SERVER_HOST, TCP_PORT, UDP_PORT)
    try:
        server.start()
        while True:
            threading.Event().wait(1)
    except KeyboardInterrupt:
        logging.info("Keyboard interrupt received. Stopping server...")
    finally:
        server.stop()