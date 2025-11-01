"""
Video conferencing module for the LAN Collaboration Suite.

Phase 5.3 Self-View Fix:
- Added 'local_frame_captured' signal to emit raw frames
  for the local client's self-view.
"""

import cv2
import logging
import numpy as np # <-- Added for frame copy
from PyQt5.QtCore import QObject, pyqtSignal, pyqtSlot, QTimer
from config import VIDEO_RESOLUTION, VIDEO_FPS, VIDEO_QUALITY

# Packet type identifier
VIDEO_PACKET_TYPE = b'\x02'

class VideoHandler(QObject):
    """
    Manages all client-side video capture and encoding in a
    dedicated QThread.
    """

    # Signal to send data to the ClientCore's UDP socket
    send_udp_signal = pyqtSignal(bytes)
    # Signal to send raw frame to MainWindow for self-view
    local_frame_captured = pyqtSignal(np.ndarray) # <-- ADDED
    error_signal = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self.capture = None
        self.timer = QTimer(self)
        self.running = False

        # JPEG compression parameters
        self.jpeg_params = [int(cv2.IMWRITE_JPEG_QUALITY), VIDEO_QUALITY]

    @pyqtSlot()
    def start(self):
        """Initializes and starts the video capture."""
        if self.running:
            return

        logging.info("Starting video module...")
        try:
            self.capture = cv2.VideoCapture(0) # Open default webcam
            if not self.capture.isOpened():
                raise IOError("Cannot open webcam.")

            self.capture.set(cv2.CAP_PROP_FRAME_WIDTH, VIDEO_RESOLUTION[0])
            self.capture.set(cv2.CAP_PROP_FRAME_HEIGHT, VIDEO_RESOLUTION[1])
            self.capture.set(cv2.CAP_PROP_FPS, VIDEO_FPS)

            # Use QTimer to poll the webcam
            self.timer.timeout.connect(self._capture_frame)
            self.timer.start(int(1000 / VIDEO_FPS))
            self.running = True
            logging.info("Video capture started.")

        except Exception as e:
            logging.error(f"Failed to initialize webcam: {e}")
            self.error_signal.emit(f"Failed to start video: {e}")
            self.stop()

    @pyqtSlot()
    def stop(self):
        """Stops video capture."""
        if not self.running:
            return

        logging.info("Stopping video module...")
        self.running = False
        self.timer.stop()

        if self.capture:
            self.capture.release()
            self.capture = None

        logging.info("Video module stopped.")

    def _capture_frame(self):
        """
        Called by the QTimer. Reads, resizes, compresses,
        and emits one video frame.
        """
        try:
            ret, frame = self.capture.read()
            if not ret:
                logging.warning("Failed to grab video frame.")
                return

            # --- Emit raw frame for self-view ---
            # Send a *copy* to avoid race conditions if encoding takes time
            self.local_frame_captured.emit(frame.copy()) # <-- ADDED

            # Compress to JPEG
            ret, jpeg_bytes = cv2.imencode('.jpg', frame, self.jpeg_params)
            if not ret:
                logging.warning("Failed to encode frame to JPEG.")
                return

            # Prepend the video packet type (0x02)
            packet = VIDEO_PACKET_TYPE + jpeg_bytes.tobytes()
            self.send_udp_signal.emit(packet)

        except Exception as e:
            if self.running:
                logging.error(f"Error in video capture loop: {e}")