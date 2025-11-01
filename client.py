"""
Main client application for the LAN Collaboration Suite.
Provides the GUI (using PyQt5) and handles communication with the server.

Phase 6.2 Screen Share Threading Fix and UI Refinement:
- Moved mss.mss() initialization into ScreenShareHandler.init_worker.
- Connected screen_share_thread.started signal in MainWindow.__init__.
- Refined UI switching logic in presenter start/stop handlers.
"""

import os
import sys

# --- FIX FOR WAYLAND WARNING (MOVED TO TOP) ---
# This must be done *before* importing any PyQt modules
if os.environ.get("XDG_SESSION_TYPE") == "wayland":
    os.environ["QT_QPA_PLATFORM"] = "wayland"
# --- END FIX ---

import socket
import logging
import json
import struct
import cv2
import numpy as np
import math
import base64
import io
from PIL import Image

from PyQt5.QtWidgets import (QApplication, QWidget, QVBoxLayout, QHBoxLayout,
                             QPushButton, QLineEdit, QTextEdit, QLabel,
                             QDialog, QFormLayout, QDialogButtonBox, QMessageBox,
                             QSplitter, QFrame, QListWidget, QListWidgetItem,
                             QFileDialog, QGridLayout, QSizePolicy) # Added QSizePolicy
from PyQt5.QtCore import pyqtSignal, QObject, QThread, pyqtSlot, Qt
from PyQt5.QtGui import QColor, QImage, QPixmap
from PyQt5.QtNetwork import QTcpSocket, QUdpSocket, QHostAddress

# Import constants directly
from config import (TCP_PORT, UDP_PORT, ENCODING, VIDEO_RESOLUTION,
                    CLIENT_DOWNLOADS_DIR)

from file_share_module import FileProgressDialog, FileTransferWorker
from audio_module import AudioHandler, AUDIO_PACKET_TYPE
from video_module import VideoHandler, VIDEO_PACKET_TYPE
from screen_share_module import ScreenShareHandler


# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - [CLIENT] - %(levelname)s - %(message)s')

# --- Placeholder styles ---
VIDEO_OFF_STYLE = "background-color: #111; color: gray; border: 1px solid #555;"
VIDEO_ON_STYLE = "background-color: black; border: 1px solid #555;"
SCREEN_SHARE_STYLE = "background-color: #333; color: white; border: 1px solid #777;"

class LoginDialog(QDialog):
    """A simple dialog to get server IP and username."""
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Login")

        self.server_ip_input = QLineEdit("127.0.0.1")
        self.username_input = QLineEdit()

        form_layout = QFormLayout()
        form_layout.addRow("Server IP:", self.server_ip_input)
        form_layout.addRow("Username:", self.username_input)

        self.buttons = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)

        layout = QVBoxLayout()
        layout.addLayout(form_layout)
        layout.addWidget(self.buttons)
        self.setLayout(layout)

    def get_details(self):
        """Returns the entered server IP and username."""
        return self.server_ip_input.text(), self.username_input.text()


class ClientCore(QObject):
    """
    Handles all network communication for the client using Qt's network classes.
    This object is intended to be moved to a separate QThread.
    """

    # --- Signals to communicate with the Main (GUI) Thread ---
    message_received = pyqtSignal(str)
    connection_failed = pyqtSignal(str)
    connection_success = pyqtSignal()
    user_joined = pyqtSignal(str)
    user_left = pyqtSignal(str)
    user_list_received = pyqtSignal(list)

    file_upload_ready = pyqtSignal(dict)
    file_download_ready = pyqtSignal(dict)
    file_available = pyqtSignal(dict)
    file_error = pyqtSignal(str)
    file_list_received = pyqtSignal(list)

    # --- Phase 4/5: Media Signals ---
    audio_packet_received = pyqtSignal(bytes)
    video_frame_received = pyqtSignal(str, np.ndarray) # username, frame
    user_video_stopped = pyqtSignal(str)

    # --- Phase 6: Screen Share Signals ---
    share_accepted = pyqtSignal(str)       # presenter username
    share_rejected = pyqtSignal(str)       # reason message
    presenter_started = pyqtSignal(str)    # presenter username
    screen_frame_received = pyqtSignal(str) # base64 string
    presenter_stopped = pyqtSignal()

    def __init__(self):
        super().__init__()

        self.server_ip = None
        self.username = None

        self.tcp_socket = None
        self.udp_socket = None

        self.is_connected = False
        self._tcp_buffer = b''
        self._expected_msg_len = None

    @pyqtSlot()
    def init_worker(self):
        """
        Slot called by the QThread's started() signal.
        This is where sockets are created, ensuring they
        live in the worker thread.
        """
        logging.info("Worker thread started. Initializing sockets.")

        self.tcp_socket = QTcpSocket()
        self.udp_socket = QUdpSocket()

        self.tcp_socket.connected.connect(self.on_tcp_connected)
        self.tcp_socket.readyRead.connect(self.on_tcp_ready_read)
        self.tcp_socket.error.connect(lambda e: self.on_tcp_error(e))
        self.tcp_socket.disconnected.connect(self.on_tcp_disconnected)

        self.udp_socket.readyRead.connect(self.on_udp_ready_read)


    @pyqtSlot(str, str)
    def connect_to_server(self, server_ip, username):
        """
        Slot to initiate connection. Called from the main thread.
        """
        self.server_ip = server_ip
        self.username = username
        self.is_connected = False
        self._tcp_buffer = b''
        self._expected_msg_len = None

        if not self.tcp_socket:
            logging.error("Worker not initialized. Sockets are None.")
            self.connection_failed.emit("Worker thread failed to start.")
            return

        logging.info(f"Connecting to {server_ip}:{TCP_PORT} as {username}...")
        try:
            self.tcp_socket.abort()
            self.udp_socket.abort()
            self.tcp_socket.connectToHost(self.server_ip, TCP_PORT)

            if not self.udp_socket.bind(QHostAddress.Any, 0):
                logging.error("Failed to bind UDP socket.")
                self.connection_failed.emit("Failed to bind UDP socket.")

        except Exception as e:
            logging.error(f"Error during connection setup: {e}")
            self.connection_failed.emit(str(e))

    @pyqtSlot()
    def disconnect_from_server(self):
        """Slot to gracefully disconnect."""
        logging.info("Disconnecting...")
        self.is_connected = False
        if self.tcp_socket:
            self.tcp_socket.abort()
        if self.udp_socket:
            self.udp_socket.abort()

    @pyqtSlot(str, dict)
    def send_control_message(self, msg_type, payload):
        """Slot to send a generic control message (TCP)."""
        if self.is_connected and self.tcp_socket:
            self._send_tcp_message(msg_type, payload)

    @pyqtSlot(bytes)
    def send_udp_packet(self, data):
        """Slot to send raw bytes to the server's UDP port."""
        if self.is_connected and self.udp_socket:
            try:
                self.udp_socket.writeDatagram(
                    data, QHostAddress(self.server_ip), UDP_PORT
                )
            except Exception as e:
                logging.warning(f"Failed to send UDP packet: {e}")

    def _send_tcp_message(self, message_type: str, payload: dict):
        """Internal helper to serialize and send a TCP message."""
        try:
            data = {
                'type': message_type,
                'payload': payload
            }
            json_data = json.dumps(data).encode(ENCODING)
            message_length = struct.pack('>I', len(json_data))

            self.tcp_socket.write(message_length + json_data)

        except (struct.error, json.JSONDecodeError, socket.error) as e:
            logging.error(f"Error sending TCP message: {e}")
        except Exception as e:
            logging.error(f"An unexpected error occurred in _send_tcp_message: {e}")

    # --- Internal Signal Handlers (Slots) ---

    def on_tcp_connected(self):
        """Called by QTcpSocket when connection is established."""
        logging.info("TCP socket connected. Sending join request.")

        my_udp_port = self.udp_socket.localPort()
        if not my_udp_port:
            logging.error("UDP socket not bound, cannot join.")
            self.connection_failed.emit("UDP port not available.")
            return

        join_payload = {'username': self.username, 'udp_port': my_udp_port}
        self._send_tcp_message('join', join_payload)

    def on_tcp_error(self, socket_error):
        """Called by QTcpSocket on error."""
        error_msg = self.tcp_socket.errorString()
        logging.error(f"TCP Socket Error: {error_msg}")
        if not self.is_connected:
            self.connection_failed.emit(error_msg)
        self.is_connected = False

    def on_tcp_disconnected(self):
        """Called by QTcpSocket when disconnected."""
        if self.is_connected:
            logging.warning("Server closed the connection.")
            self.message_received.emit("[SYSTEM] Server disconnected.")

        self.is_connected = False
        self._tcp_buffer = b''
        self._expected_msg_len = None

    def on_tcp_ready_read(self):
        """Called by QTcpSocket when new TCP data is available."""
        try:
            self._tcp_buffer += bytes(self.tcp_socket.readAll())

            while True:
                if self._expected_msg_len is None:
                    if len(self._tcp_buffer) >= 4:
                        len_bytes = self._tcp_buffer[:4]
                        self._expected_msg_len = struct.unpack('>I', len_bytes)[0]
                        self._tcp_buffer = self._tcp_buffer[4:]
                    else:
                        break

                if self._expected_msg_len is not None:
                    if len(self._tcp_buffer) >= self._expected_msg_len:
                        msg_bytes = self._tcp_buffer[:self._expected_msg_len]
                        self._tcp_buffer = self._tcp_buffer[self._expected_msg_len:]
                        self._expected_msg_len = None

                        try:
                            json_data = json.loads(msg_bytes.decode(ENCODING))
                            self._process_message(json_data)
                        except (json.JSONDecodeError, UnicodeDecodeError) as e:
                            logging.warning(f"Failed to decode message: {e}")

                    else:
                        break

        except Exception as e:
            logging.error(f"Error in on_tcp_ready_read: {e}")
            self._tcp_buffer = b''
            self._expected_msg_len = None

    def _process_message(self, message: dict):
        """Handles the logic for different message types."""
        msg_type = message.get('type')
        payload = message.get('payload', {})

        # --- Standard messages ---
        if msg_type == 'join_success': self.is_connected = True; self.connection_success.emit()
        elif msg_type == 'join_error': self.connection_failed.emit(payload.get('message', "Unknown join error")); self.disconnect_from_server()
        elif msg_type == 'user_list': self.user_list_received.emit(payload.get('users', []))
        elif msg_type == 'chat':
            username = payload.get('username', 'Unknown')
            text = payload.get('text', '')
            timestamp = payload.get('timestamp', '00:00:00')
            display_name = "You" if username == self.username else username
            formatted_message = f"[{timestamp}] {display_name}: {text}"
            self.message_received.emit(formatted_message)
        elif msg_type == 'user_joined':
            username = payload.get('username', 'Unknown')
            self.user_joined.emit(username)
            self.message_received.emit(f"[SYSTEM] {username} has joined.")
        elif msg_type == 'user_left':
            username = payload.get('username', 'Unknown')
            self.user_left.emit(username)
            self.message_received.emit(f"[SYSTEM] {username} has left.")
        elif msg_type == 'user_video_stopped':
            username = payload.get('username')
            if username: self.user_video_stopped.emit(username)
        # --- File messages ---
        elif msg_type == 'file_upload_ready': self.file_upload_ready.emit(payload)
        elif msg_type == 'file_download_ready': self.file_download_ready.emit(payload)
        elif msg_type == 'file_available': self.file_available.emit(payload)
        elif msg_type == 'file_error': self.file_error.emit(payload.get('message', 'Unknown file error'))
        elif msg_type == 'file_list': self.file_list_received.emit(payload.get('files', []))
        # --- Screen Share messages ---
        elif msg_type == 'share_accepted': self.share_accepted.emit(payload.get('presenter'))
        elif msg_type == 'share_rejected': self.share_rejected.emit(payload.get('message'))
        elif msg_type == 'presenter_started': self.presenter_started.emit(payload.get('presenter'))
        elif msg_type == 'screen_frame': self.screen_frame_received.emit(payload.get('frame'))
        elif msg_type == 'presenter_stopped': self.presenter_stopped.emit()
        # --- Unknown ---
        else:
            logging.warning(f"Received unknown message type: {msg_type}")

    @pyqtSlot()
    def on_udp_ready_read(self):
        """Called by QUdpSocket when new UDP datagrams are available."""
        while self.udp_socket.hasPendingDatagrams():
            try:
                datagram = self.udp_socket.receiveDatagram()
                data = bytes(datagram.data()) # Convert immediately

                if not data:
                    continue

                packet_type = data[0:1]

                if packet_type == AUDIO_PACKET_TYPE:
                    self.audio_packet_received.emit(data)

                elif packet_type == VIDEO_PACKET_TYPE:
                    try:
                        username_len = struct.unpack('B', data[1:2])[0]
                        username_end = 2 + username_len
                        username = data[2:username_end].decode(ENCODING)
                        jpeg_bytes = data[username_end:]

                        frame = cv2.imdecode(
                            np.frombuffer(jpeg_bytes, dtype=np.uint8),
                            cv2.IMREAD_COLOR
                        )

                        if frame is not None:
                            self.video_frame_received.emit(username, frame)
                        else:
                            logging.warning(f"Failed to decode video frame from {username}")

                    except (IndexError, struct.error, UnicodeDecodeError) as e:
                        logging.warning(f"Received malformed video packet: {e}")

            except Exception as e:
                logging.warning(f"Error processing UDP datagram: {e}")


class MainWindow(QWidget):
    """Main application window."""

    # --- Signals to communicate with the Worker Thread ---
    trigger_connect = pyqtSignal(str, str)
    trigger_disconnect = pyqtSignal()
    trigger_send_control_message = pyqtSignal(str, dict)

    # --- Media Signals ---
    trigger_start_audio = pyqtSignal(str)
    trigger_stop_audio = pyqtSignal()
    trigger_start_video = pyqtSignal()
    trigger_stop_video = pyqtSignal()
    trigger_start_sharing = pyqtSignal()
    trigger_stop_sharing = pyqtSignal()

    def __init__(self):
        super().__init__()
        self.setWindowTitle("LAN Collaboration Suite")
        self.setGeometry(100, 100, 900, 700)

        self.available_files = {}
        self.active_transfers = {}
        self.transfer_id_counter = 0
        self.server_ip = ""
        self.current_username = ""
        self.users = set()

        self.is_audio_active = False
        self.is_video_active = False
        self.is_sharing_active = False # Are *we* sharing?
        self.current_presenter = None  # Who is currently sharing?

        self.user_video_labels = {}
        self.video_grid_layout = None
        self.screen_share_label = None # Dedicated label for receiving screen share

        # --- Set up Threads ---
        self.worker_thread = QThread()
        self.client_core = ClientCore()
        self.client_core.moveToThread(self.worker_thread)
        self.worker_thread.started.connect(self.client_core.init_worker)

        self.audio_thread = QThread()
        self.audio_handler = AudioHandler()
        self.audio_handler.moveToThread(self.audio_thread)

        self.video_thread = QThread()
        self.video_handler = VideoHandler()
        self.video_handler.moveToThread(self.video_thread)

        self.screen_share_thread = QThread()
        self.screen_share_handler = ScreenShareHandler()
        self.screen_share_handler.moveToThread(self.screen_share_thread)
        self.screen_share_thread.started.connect(self.screen_share_handler.init_worker) # Connect started

        # --- Connect signals ---
        self._connect_signals()

        # Start the threads
        self.worker_thread.start()
        self.audio_thread.start()
        self.video_thread.start()
        self.screen_share_thread.start()

        os.makedirs(CLIENT_DOWNLOADS_DIR, exist_ok=True)
        self.init_ui()
        self.show_login_dialog()

    def _connect_signals(self):
        """Helper method to connect all signals."""
        # GUI -> Network Core
        self.trigger_connect.connect(self.client_core.connect_to_server)
        self.trigger_disconnect.connect(self.client_core.disconnect_from_server)
        self.trigger_send_control_message.connect(self.client_core.send_control_message)

        # Network Core -> GUI
        self.client_core.message_received.connect(self.append_chat_message)
        self.client_core.connection_failed.connect(self.on_connection_failed)
        self.client_core.connection_success.connect(self.on_connection_success)
        self.client_core.user_joined.connect(self.add_user_to_list)
        self.client_core.user_left.connect(self.remove_user_from_list)
        self.client_core.user_list_received.connect(self.on_user_list_received)

        # File Signals (Network Core <-> GUI)
        self.client_core.file_upload_ready.connect(self.on_file_upload_ready)
        self.client_core.file_download_ready.connect(self.on_file_download_ready)
        self.client_core.file_available.connect(self.on_file_available)
        self.client_core.file_error.connect(self.on_file_error)
        self.client_core.file_list_received.connect(self.on_file_list_received)

        # Audio Signals
        self.trigger_start_audio.connect(self.audio_handler.start)
        self.trigger_stop_audio.connect(self.audio_handler.stop)
        self.audio_handler.send_udp_signal.connect(self.client_core.send_udp_packet)
        self.client_core.audio_packet_received.connect(self.audio_handler.process_incoming_packet)
        self.client_core.user_left.connect(self.audio_handler.remove_user)
        self.audio_handler.error_signal.connect(lambda msg: QMessageBox.warning(self, "Audio Error", msg))

        # Video Signals
        self.trigger_start_video.connect(self.video_handler.start)
        self.trigger_stop_video.connect(self.video_handler.stop)
        self.video_handler.send_udp_signal.connect(self.client_core.send_udp_packet)
        self.client_core.video_frame_received.connect(self.on_video_frame_received)
        self.video_handler.local_frame_captured.connect(lambda frame: self.on_video_frame_received(self.current_username, frame))
        self.client_core.user_left.connect(self.on_user_left_video)
        self.client_core.user_video_stopped.connect(self.on_user_video_stopped)
        self.video_handler.error_signal.connect(lambda msg: QMessageBox.warning(self, "Video Error", msg))

        # Screen Share Signals
        self.trigger_start_sharing.connect(self.screen_share_handler.start)
        self.trigger_stop_sharing.connect(self.screen_share_handler.stop)
        self.screen_share_handler.send_frame_signal.connect(self.on_send_screen_frame)
        self.screen_share_handler.error_signal.connect(lambda msg: QMessageBox.warning(self, "Screen Share Error", msg))
        self.client_core.share_accepted.connect(self.on_share_accepted)
        self.client_core.share_rejected.connect(self.on_share_rejected)
        self.client_core.presenter_started.connect(self.on_presenter_started)
        self.client_core.screen_frame_received.connect(self.on_screen_frame_received)
        self.client_core.presenter_stopped.connect(self.on_presenter_stopped)

    def init_ui(self):
        """Initializes the main application UI components."""

        main_layout = QHBoxLayout(self)
        self.splitter = QSplitter(Qt.Horizontal)

        # --- Left Panel ---
        left_frame = QFrame()
        left_frame.setFrameShape(QFrame.StyledPanel)
        left_layout = QVBoxLayout(left_frame)

        # --- Video Grid / Screen Share Area ---
        self.media_display_widget = QWidget()
        self.media_display_layout = QVBoxLayout(self.media_display_widget)
        self.media_display_layout.setContentsMargins(0,0,0,0)

        # Video Grid (initially hidden)
        self.video_grid_widget = QWidget()
        self.video_grid_layout = QGridLayout(self.video_grid_widget)
        self.video_grid_widget.setStyleSheet("background-color: black;")
        self.video_grid_widget.setMinimumSize(VIDEO_RESOLUTION[0], VIDEO_RESOLUTION[1])
        self.video_grid_widget.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        self.media_display_layout.addWidget(self.video_grid_widget)

        # Screen Share Label (initially hidden)
        self.screen_share_label = QLabel("No presentation active")
        self.screen_share_label.setAlignment(Qt.AlignCenter)
        self.screen_share_label.setStyleSheet(SCREEN_SHARE_STYLE)
        self.screen_share_label.setMinimumSize(VIDEO_RESOLUTION[0], VIDEO_RESOLUTION[1])
        self.screen_share_label.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        self.media_display_layout.addWidget(self.screen_share_label)
        self.screen_share_label.hide() # Hide initially

        # --- Controls ---
        control_layout = QHBoxLayout()
        self.vid_button = QPushButton("Start Video")
        self.aud_button = QPushButton("Start Audio")
        self.scr_button = QPushButton("Share Screen") # Connect later
        self.file_button = QPushButton("Send File")

        self.file_button.clicked.connect(self.on_send_file_clicked)
        self.aud_button.clicked.connect(self.toggle_audio)
        self.vid_button.clicked.connect(self.toggle_video)
        self.scr_button.clicked.connect(self.toggle_sharing) # Connect screen share

        control_layout.addWidget(self.vid_button)
        control_layout.addWidget(self.aud_button)
        control_layout.addWidget(self.scr_button)
        control_layout.addWidget(self.file_button)

        left_layout.addWidget(self.media_display_widget, 1) # Add the container
        left_layout.addLayout(control_layout)

        self.splitter.addWidget(left_frame)

        # --- Right Panel (remains the same) ---
        right_frame = QFrame()
        right_frame.setFrameShape(QFrame.StyledPanel)
        right_layout = QVBoxLayout(right_frame)

        right_layout.addWidget(QLabel("User List"))
        self.user_list_display = QListWidget()
        self.user_list_display.setFixedHeight(120)
        self.user_list_display.setStyleSheet("background-color: white; border: 1px solid #ccc; border-radius: 4px;")

        right_layout.addWidget(self.user_list_display)
        right_layout.addWidget(QLabel("Shared Files (Double-click to download)"))
        self.shared_files_list = QListWidget()
        self.shared_files_list.setFixedHeight(120)
        self.shared_files_list.setStyleSheet("background-color: white; border: 1px solid #ccc; border-radius: 4px;")
        self.shared_files_list.itemDoubleClicked.connect(self.on_download_file_clicked)
        right_layout.addWidget(self.shared_files_list)

        right_layout.addWidget(QLabel("Group Chat"))
        self.chat_display = QTextEdit()
        self.chat_display.setReadOnly(True)
        self.chat_display.setStyleSheet("background-color: white; border: 1px solid #ccc; border-radius: 4px;")

        self.chat_input = QLineEdit()
        self.chat_input.setPlaceholderText("Type a message and press Enter...")
        self.chat_input.returnPressed.connect(self.send_chat)
        self.chat_input.setStyleSheet("border: 1px solid #ccc; border-radius: 4px; padding: 5px;")

        right_layout.addWidget(self.chat_display, 1)
        right_layout.addWidget(self.chat_input)

        self.splitter.addWidget(right_frame)

        self.splitter.setSizes([650, 250])
        main_layout.addWidget(self.splitter)

        self.set_controls_enabled(False)

    def set_controls_enabled(self, enabled: bool):
        """Enables or disables UI controls, considering presenter state."""
        base_enabled = enabled and self.client_core.is_connected

        # Basic controls enabled if connected
        self.aud_button.setEnabled(base_enabled)
        self.file_button.setEnabled(base_enabled)
        self.chat_input.setEnabled(base_enabled)

        # Video/Screen share buttons depend on presenter state
        is_presenting = self.current_presenter is not None
        we_are_presenter = self.current_presenter == self.current_username

        # Can start video ONLY if connected AND no one is presenting
        can_start_video = base_enabled and not is_presenting
        self.vid_button.setEnabled(can_start_video or self.is_video_active) # Can always stop

        # Can start sharing ONLY if connected AND no one is presenting OR we are presenting
        can_start_sharing = base_enabled and (not is_presenting or we_are_presenter)
        self.scr_button.setEnabled(can_start_sharing)

        # Update screen share button text
        if is_presenting:
            if we_are_presenter:
                self.scr_button.setText("Stop Sharing")
                self.scr_button.setStyleSheet("background-color: #f44336; color: white;")
            else:
                self.scr_button.setText(f"{self.current_presenter} is sharing")
                self.scr_button.setStyleSheet("") # Reset style
        else:
            self.scr_button.setText("Share Screen")
            self.scr_button.setStyleSheet("")

    def show_login_dialog(self):
        """Shows the login dialog and attempts connection."""
        login_dialog = LoginDialog(self)
        if login_dialog.exec_() == QDialog.Accepted:
            ip, username = login_dialog.get_details()
            if not ip or not username:
                QMessageBox.warning(self, "Input Error", "Server IP and Username cannot be empty.")
                self.show_login_dialog()
                return

            self.current_username = username
            self.server_ip = ip

            # --- Reset All State ---
            self.users.clear()
            self.available_files.clear()
            self.is_audio_active = False
            self.is_video_active = False
            self.is_sharing_active = False
            self.current_presenter = None
            # Stop any running media handlers
            self.trigger_stop_audio.emit()
            self.trigger_stop_video.emit()
            self.trigger_stop_sharing.emit()
            # Reset UI elements
            self.update_user_list()
            self.shared_files_list.clear()
            self.chat_display.clear()
            for label in self.user_video_labels.values():
                label.deleteLater()
            self.user_video_labels.clear()
            self._update_video_grid()
            self.aud_button.setText("Start Audio")
            self.aud_button.setStyleSheet("")
            self.vid_button.setText("Start Video")
            self.vid_button.setStyleSheet("")
            self.scr_button.setText("Share Screen")
            self.scr_button.setStyleSheet("")
            self.scr_button.setEnabled(False) # Disable until connected
            self.video_grid_widget.show() # Ensure video grid is default view
            self.screen_share_label.hide()
            self.screen_share_label.setText("No presentation active") # Reset text
            # --- End Reset ---

            self.append_chat_message(f"[SYSTEM] Connecting to {ip} as {username}...")
            self.trigger_connect.emit(ip, username)
        else:
            sys.exit(0)

    def send_chat(self):
        """Sends the text from the chat input box."""
        text = self.chat_input.text().strip()
        if text and self.client_core.is_connected:
            self.trigger_send_control_message.emit('chat', {'text': text})
            self.chat_input.clear()

    # --- START MEDIA TOGGLES ---
    def toggle_audio(self):
        """Handles clicks on the 'Start/Stop Audio' button."""
        if self.is_audio_active:
            self.trigger_stop_audio.emit()
            self.aud_button.setText("Start Audio")
            self.aud_button.setStyleSheet("")
        else:
            self.trigger_start_audio.emit(self.current_username)
            self.aud_button.setText("Stop Audio")
            self.aud_button.setStyleSheet("background-color: #f44336; color: white;")
        self.is_audio_active = not self.is_audio_active

    def toggle_video(self):
        """Handles clicks on the 'Start/Stop Video' button."""
        if self.current_presenter: # Cannot start/stop video if sharing
             QMessageBox.information(self, "Video Blocked", "Video cannot be changed while screen sharing is active.")
             return

        if self.is_video_active:
            self.trigger_stop_video.emit()
            self.vid_button.setText("Start Video")
            self.vid_button.setStyleSheet("")
            self.trigger_send_control_message.emit('video_stopped', {})
            self.on_user_video_stopped(self.current_username)
        else:
            self.trigger_start_video.emit()
            self.vid_button.setText("Stop Video")
            self.vid_button.setStyleSheet("background-color: #f44336; color: white;")
            # Add self-view label immediately
            self.on_video_frame_received(self.current_username, None)
        self.is_video_active = not self.is_video_active

    def toggle_sharing(self):
        """Handles clicks on the 'Share Screen' button."""
        if self.is_sharing_active:
            # --- Stop Sharing ---
            self.trigger_stop_sharing.emit() # Stop local capture
            self.trigger_send_control_message.emit('stop_share', {}) # Tell server
            # Server will broadcast 'presenter_stopped', triggering UI reset via on_presenter_stopped
        else:
            # --- Request to Start Sharing ---
            if self.is_video_active: # Stop video if active
                self.toggle_video()
            # Ask server for permission
            self.trigger_send_control_message.emit('start_share_request', {})
            # Capture starts only after 'share_accepted' is received
    # --- END MEDIA TOGGLES ---

    # --- File Transfer and List Update methods remain the same ---
    # ... update_user_list, _format_file_size, _cleanup_transfer ...
    # ... on_send_file_clicked, on_download_file_clicked ...
    # ... on_file_upload_ready, on_file_download_ready ...
    # ... add_file_to_list, on_file_available, on_file_list_received, on_file_error ...
    def update_user_list(self):
        """Refreshes the user list display."""
        self.user_list_display.clear()

        if self.current_username:
            my_item = QListWidgetItem(f"{self.current_username} (You)")
            my_item.setForeground(QColor("#007bff"))
            self.user_list_display.addItem(my_item)

        for user in sorted(list(self.users)):
            if user != self.current_username:
                self.user_list_display.addItem(user)

    def _format_file_size(self, num_bytes):
        """Converts bytes to a readable KB or MB string."""
        if num_bytes < 1024 * 1024:
            return f"{(num_bytes / 1024.0):.1f} KB"
        else:
            return f"{(num_bytes / (1024.0 * 1024.0)):.1f} MB"

    def _cleanup_transfer(self, transfer_id):
        """Shuts down and removes a transfer thread/worker/dialog."""
        if transfer_id in self.active_transfers:
            thread, worker, dialog = self.active_transfers[transfer_id]
            worker.stop()
            thread.quit()
            thread.wait(1000)
            if thread.isRunning():
                thread.terminate()
            dialog.close()
            del self.active_transfers[transfer_id]

    def on_send_file_clicked(self):
        """Opens a file dialog to select a file for uploading."""
        filepath, _ = QFileDialog.getOpenFileName(self, "Select File to Share")
        if not filepath:
            return

        filename = os.path.basename(filepath)
        size = os.path.getsize(filepath)

        self.pending_upload_path = filepath

        payload = {'filename': filename, 'size': size}
        self.trigger_send_control_message.emit('file_upload_request', payload)

    def on_download_file_clicked(self, item):
        """Initiates a download when a file in the list is double-clicked."""
        filename = item.data(Qt.UserRole)
        if not filename:
            return

        save_path = os.path.join(CLIENT_DOWNLOADS_DIR, filename)

        filepath, _ = QFileDialog.getSaveFileName(self, "Save File As...", save_path)
        if not filepath:
            return

        self.pending_download_path = filepath

        payload = {'filename': filename}
        self.trigger_send_control_message.emit('file_download_request', payload)

    @pyqtSlot(dict)
    def on_file_upload_ready(self, payload):
        port = payload['port']
        filepath = self.pending_upload_path
        filename = os.path.basename(filepath)
        size = os.path.getsize(filepath)
        transfer_id = self.transfer_id_counter
        self.transfer_id_counter += 1
        thread = QThread()
        worker = FileTransferWorker(self.server_ip, port, filepath, size, 'upload')
        dialog = FileProgressDialog("Uploading", f"Uploading {filename}...", self)
        worker.moveToThread(thread)
        worker.progress_update.connect(dialog.update_progress)
        worker.finished.connect(lambda msg: self._cleanup_transfer(transfer_id))
        worker.error.connect(lambda msg: (QMessageBox.critical(self, "Upload Failed", msg), self._cleanup_transfer(transfer_id)))
        thread.started.connect(worker.run)
        self.active_transfers[transfer_id] = (thread, worker, dialog)
        thread.start()
        dialog.show()

    @pyqtSlot(dict)
    def on_file_download_ready(self, payload):
        port = payload['port']
        filename = payload['filename']
        size = payload['size']
        filepath = self.pending_download_path
        transfer_id = self.transfer_id_counter
        self.transfer_id_counter += 1
        thread = QThread()
        worker = FileTransferWorker(self.server_ip, port, filepath, size, 'download')
        dialog = FileProgressDialog("Downloading", f"Downloading {filename}...", self)
        worker.moveToThread(thread)
        worker.progress_update.connect(dialog.update_progress)
        worker.finished.connect(lambda msg: (QMessageBox.information(self, "Download Complete", msg), self._cleanup_transfer(transfer_id)))
        worker.error.connect(lambda msg: (QMessageBox.critical(self, "Download Failed", msg), self._cleanup_transfer(transfer_id)))
        thread.started.connect(worker.run)
        self.active_transfers[transfer_id] = (thread, worker, dialog)
        thread.start()
        dialog.show()

    def add_file_to_list(self, file_data):
        filename = file_data.get('filename')
        size = file_data.get('size')
        uploader = file_data.get('uploader')
        if not all([filename, size, uploader]): return
        if filename in self.available_files: return
        self.available_files[filename] = file_data
        size_str = self._format_file_size(size)
        display_text = f"{filename} ({size_str}) - from {uploader}"
        item = QListWidgetItem(display_text)
        item.setData(Qt.UserRole, filename)
        self.shared_files_list.addItem(item)

    @pyqtSlot(dict)
    def on_file_available(self, payload): self.add_file_to_list(payload)

    @pyqtSlot(list)
    def on_file_list_received(self, files: list):
        self.shared_files_list.clear()
        self.available_files.clear()
        logging.info(f"Populating file list with {len(files)} files.")
        for file_data in files: self.add_file_to_list(file_data)

    @pyqtSlot(str)
    def on_file_error(self, error_msg): QMessageBox.warning(self, "File Error", error_msg)

    # --- START VIDEO GRID SLOTS (Refined) ---
    def _update_video_grid(self):
        """Clears and re-populates the video grid based on all connected users."""
        if self.current_presenter: return # Don't update grid if sharing active

        while self.video_grid_layout.count():
            child = self.video_grid_layout.takeAt(0)
            if child.widget():
                child.widget().setParent(None)

        all_users = sorted(list(self.users | {self.current_username}))
        num_users = len(all_users)
        if num_users == 0: return

        grid_cols = math.ceil(math.sqrt(num_users))
        grid_rows = math.ceil(num_users / grid_cols)

        for i, username in enumerate(all_users):
            label = self.user_video_labels.get(username) # Use get to avoid KeyError
            if label is None:
                display_name = "You" if username == self.current_username else username
                label = QLabel(f"{display_name} - Video Off")
                label.setAlignment(Qt.AlignCenter)
                label.setMinimumSize(320, 240)
                label.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Ignored)
                label.setStyleSheet(VIDEO_OFF_STYLE)
                self.user_video_labels[username] = label

            row = i // grid_cols
            col = i % grid_cols
            self.video_grid_layout.addWidget(label, row, col)

            if row < grid_rows: self.video_grid_layout.setRowStretch(row, 1)
            if col < grid_cols: self.video_grid_layout.setColumnStretch(col, 1)

    @pyqtSlot(str, np.ndarray)
    def on_video_frame_received(self, username, frame):
        """Renders video frame."""
        if self.current_presenter: return

        label = self.user_video_labels.get(username)
        if not label: # Label might not exist yet if grid update is pending
             logging.debug(f"Video frame received for {username} but label doesn't exist yet.")
             return # Grid update will create it soon

        if frame is None: # For starting self-view placeholder
             label.setText(f"Waiting...")
             label.setStyleSheet(VIDEO_OFF_STYLE)
             label.setAlignment(Qt.AlignCenter)
             label.setPixmap(QPixmap())
             return

        if label.text(): # Clear placeholder text
             label.setText("")
             label.setStyleSheet(VIDEO_ON_STYLE)

        try:
            display_name = "You" if username == self.current_username else username
            cv2.putText(frame, display_name, (10, 25), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 0), 2, cv2.LINE_AA)
            rgb_frame = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
            h, w, ch = rgb_frame.shape
            bytes_per_line = ch * w
            q_img = QImage(rgb_frame.data, w, h, bytes_per_line, QImage.Format_RGB888)
            pixmap = QPixmap.fromImage(q_img)
            label.setPixmap(pixmap.scaled(label.size(), Qt.KeepAspectRatio, Qt.SmoothTransformation))
        except Exception as e:
            logging.error(f"Error rendering video frame for {username}: {e}")

    @pyqtSlot(str)
    def on_user_left_video(self, username):
        """Remove video widget on disconnect."""
        if username in self.user_video_labels:
            logging.info(f"User {username} disconnected, removing video label.")
            label = self.user_video_labels.pop(username)
            label.deleteLater()
            self._update_video_grid()

    @pyqtSlot(str)
    def on_user_video_stopped(self, username):
        """Update label when video stops."""
        label = self.user_video_labels.get(username)
        if label:
            logging.info(f"User {username} stopped video feed.")
            label.setPixmap(QPixmap()) # Clear pixmap
            display_name = "You" if username == self.current_username else username
            label.setText(f"{display_name} - Video Off")
            label.setStyleSheet(VIDEO_OFF_STYLE)
            label.setAlignment(Qt.AlignCenter)
    # --- END VIDEO GRID SLOTS ---

    # --- START SCREEN SHARE SLOTS ---
    @pyqtSlot(str)
    def on_send_screen_frame(self, base64_frame):
        """Sends captured screen frame and displays locally."""
        if self.is_sharing_active:
             self.on_screen_frame_received(base64_frame) # Show locally
             self.trigger_send_control_message.emit('screen_frame', {'frame': base64_frame}) # Send

    @pyqtSlot(str)
    def on_share_accepted(self, presenter):
        """Server accepted our request."""
        logging.info("Screen share request accepted.")
        self.is_sharing_active = True
        self.current_presenter = presenter
        self.trigger_start_sharing.emit() # Start capture now
        self.set_controls_enabled(True) # Update buttons
        self.video_grid_widget.hide()
        self.screen_share_label.setText("You are presenting...")
        self.screen_share_label.setStyleSheet(SCREEN_SHARE_STYLE)
        self.screen_share_label.setPixmap(QPixmap())
        self.screen_share_label.show()

    @pyqtSlot(str)
    def on_share_rejected(self, reason):
        """Server rejected our request."""
        logging.warning(f"Screen share request rejected: {reason}")
        QMessageBox.warning(self, "Share Rejected", reason)
        self.is_sharing_active = False # Ensure flag is false
        self.set_controls_enabled(True) # Update buttons

    @pyqtSlot(str)
    def on_presenter_started(self, presenter):
        """Another user started presenting."""
        logging.info(f"{presenter} started screen sharing.")
        self.current_presenter = presenter
        # Stop local video if running
        if self.is_video_active: self.toggle_video()
        # Update UI
        self.set_controls_enabled(True) # Update buttons
        self.video_grid_widget.hide()
        self.screen_share_label.setText(f"Viewing {presenter}'s screen...")
        self.screen_share_label.setStyleSheet(SCREEN_SHARE_STYLE)
        self.screen_share_label.setPixmap(QPixmap())
        self.screen_share_label.show()

    @pyqtSlot(str)
    def on_screen_frame_received(self, base64_frame):
        """Displays received/local screen frame."""
        display_target = None
        if self.is_sharing_active: display_target = self.screen_share_label
        elif self.current_presenter: display_target = self.screen_share_label
        else: return

        try:
            jpeg_bytes = base64.b64decode(base64_frame)
            img_buffer = io.BytesIO(jpeg_bytes)
            img = Image.open(img_buffer)
            if img.mode != "RGB": img = img.convert("RGB")
            q_img = QImage(img.tobytes("raw", "RGB"), img.width, img.height, QImage.Format_RGB888)
            pixmap = QPixmap.fromImage(q_img)
            display_target.setPixmap(pixmap.scaled(display_target.size(), Qt.KeepAspectRatio, Qt.SmoothTransformation))
            if display_target.text(): display_target.setText("") # Clear placeholder
        except Exception as e:
            logging.error(f"Error decoding/displaying screen frame: {e}")

    @pyqtSlot()
    def on_presenter_stopped(self):
        """Presenter stopped sharing."""
        logging.info("Presenter stopped screen sharing.")
        was_us = self.is_sharing_active
        self.current_presenter = None
        self.is_sharing_active = False # Reset flag regardless

        if was_us: self.trigger_stop_sharing.emit() # Ensure local stops

        # Reset UI for everyone
        self.set_controls_enabled(True) # Update buttons
        self.screen_share_label.hide()
        self.screen_share_label.setText("No presentation active")
        self.screen_share_label.setPixmap(QPixmap())
        self.video_grid_widget.show()
        self._update_video_grid() # Rebuild grid
    # --- END SCREEN SHARE SLOTS ---

    # --- GUI Slots ---
    @pyqtSlot(str)
    def append_chat_message(self, message: str): self.chat_display.append(message)

    @pyqtSlot(str)
    def on_connection_failed(self, error_msg: str):
        QMessageBox.critical(self, "Connection Failed", error_msg)
        self.append_chat_message(f"[SYSTEM] Connection failed. Please restart.")
        self.set_controls_enabled(False) # Disable controls before reset
        if self.is_audio_active: self.toggle_audio()
        if self.is_video_active: self.toggle_video()
        if self.is_sharing_active or self.current_presenter:
            # Need to manually reset state if share was active during failure
            self.trigger_stop_sharing.emit() # Stop capture if we were sharing
            self.is_sharing_active = False
            self.current_presenter = None
            self.on_presenter_stopped() # Trigger UI reset too
        # Reset lists and show login
        self.users.clear(); self.available_files.clear(); self.current_username = ""
        self.update_user_list(); self.shared_files_list.clear()
        self.show_login_dialog()

    @pyqtSlot()
    def on_connection_success(self):
        self.append_chat_message("[SYSTEM] Successfully connected to server!")
        self.set_controls_enabled(True)
        # user list/grid updated via user_list_received/user_joined
        self.update_user_list()
        self._update_video_grid()
        self.setWindowTitle(f"LAN Collab Suite - {self.current_username}")

    @pyqtSlot(str)
    def add_user_to_list(self, username: str):
        if username == self.current_username: return
        self.users.add(username)
        self.update_user_list()
        self._update_video_grid()

    @pyqtSlot(str)
    def remove_user_from_list(self, username: str):
        was_presenter = (self.current_presenter == username)
        self.users.discard(username)
        self.update_user_list()
        # on_user_left_video handles video label removal
        if was_presenter: self.on_presenter_stopped() # Server handles broadcast, but be defensive
        else: self._update_video_grid() # Update grid layout

    @pyqtSlot(list)
    def on_user_list_received(self, users: list):
        self.users.update(users)
        self.update_user_list()
        self._update_video_grid()

    def closeEvent(self, event):
        """Disconnect and stop threads on close."""
        logging.info("Window closing, shutting down threads...")
        self.trigger_stop_audio.emit()
        self.trigger_stop_video.emit()
        self.trigger_stop_sharing.emit()

        self.audio_thread.quit()
        self.video_thread.quit()
        self.screen_share_thread.quit()

        threads = [self.audio_thread, self.video_thread, self.screen_share_thread]
        names = ["Audio", "Video", "Screen Share"]
        for thread, name in zip(threads, names):
            if not thread.wait(1000):
                logging.warning(f"{name} thread did not stop gracefully. Terminating.")
                thread.terminate()

        self.trigger_disconnect.emit()
        self.worker_thread.quit()
        if not self.worker_thread.wait(3000):
            logging.warning("Network worker thread did not stop gracefully. Terminating.")
            self.worker_thread.terminate()

        event.accept()

if __name__ == "__main__":
    app = QApplication(sys.argv)
    from PyQt5.QtWidgets import QSizePolicy # Import needed for grid stretch
    window = MainWindow()
    window.show()
    sys.exit(app.exec_())