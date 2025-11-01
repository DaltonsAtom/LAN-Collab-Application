"""
Screen sharing module using mss for capture and Pillow for encoding.

Phase 6.3 Threading Fix Attempt 2:
- Added checks for self.sct validity within _capture_screen.
- Wrapped self.sct.close() in stop() with a try/except
  to handle potential AttributeError during shutdown.
"""

import mss
import mss.tools
from PIL import Image
import io
import base64
import logging
from PyQt5.QtCore import QObject, pyqtSignal, pyqtSlot, QTimer, QThread # Added QThread for logging

# Target FPS for screen capture
SHARE_FPS = 5
# JPEG Quality for screen sharing (higher than video)
SHARE_QUALITY = 90

class ScreenShareHandler(QObject):
    """
    Captures the screen, encodes frames, and emits them for sending.
    Runs in its own QThread.
    """
    send_frame_signal = pyqtSignal(str) # Base64 encoded JPEG string
    error_signal = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self.sct = None
        self.monitor = None
        self.timer = QTimer(self)
        self.running = False

    @pyqtSlot()
    def init_worker(self):
        """Initializes mss within the worker thread."""
        current_thread = QThread.currentThread()
        logging.info(f"Screen share init_worker running in thread: {current_thread}")
        try:
            self.sct = mss.mss()
            if not self.sct.monitors:
                 raise ValueError("No monitors found by mss.")
            monitor_index = 1 if len(self.sct.monitors) > 1 else 0
            if monitor_index >= len(self.sct.monitors):
                 raise ValueError(f"Monitor index {monitor_index} out of bounds.")
            self.monitor = self.sct.monitors[monitor_index]
            logging.info(f"Selected monitor for capture: {self.monitor}")
            if not self.monitor:
                 raise ValueError("Could not select a valid monitor for capture.")
        except Exception as e:
            logging.exception(f"Failed to initialize mss in worker thread: {e}")
            self.error_signal.emit(f"Screen share init error: {e}")
            self.sct = None

    @pyqtSlot()
    def start(self):
        """Starts the screen capture timer."""
        if self.running:
             return
        if not self.sct:
            logging.error("Cannot start screen share: mss object not initialized.")
            self.error_signal.emit("Screen share failed to initialize.")
            return

        logging.info("Starting screen share capture...")
        try:
            self.timer.timeout.connect(self._capture_screen)
            self.timer.start(int(1000 / SHARE_FPS))
            self.running = True
            logging.info(f"Screen capture timer started at {SHARE_FPS} FPS.")

        except Exception as e:
            logging.error(f"Failed to start screen capture timer: {e}")
            self.error_signal.emit(f"Screen share error: {e}")
            self.stop() # Ensure cleanup if start fails

    @pyqtSlot()
    def stop(self):
        """Stops screen capture."""
        if not self.running:
            return # Avoid duplicate stops or stopping if never started
        logging.info("Stopping screen share capture...")
        self.running = False # Set flag first
        self.timer.stop()

        # --- Safer close ---
        if self.sct:
            try:
                # This is where the AttributeError was happening
                self.sct.close()
                logging.info("mss closed successfully.")
            except AttributeError as ae:
                 # Catch the specific error related to '_thread._local'
                 logging.warning(f"AttributeError during mss.close(): {ae}. Likely thread-related, continuing shutdown.")
            except Exception as e:
                 logging.error(f"Unexpected error closing mss: {e}")
            finally:
                 # Ensure sct is always set to None after attempting close
                 self.sct = None
        # --- End Safer close ---

        self.monitor = None
        logging.info("Screen capture stopped.")

    def _capture_screen(self):
        """Captures, encodes, and emits one screen frame."""
        # Check running state and sct object validity *before* trying to use sct
        if not self.running or not self.sct:
             if self.running and not self.sct:
                 logging.warning("_capture_screen called but sct is None. Stopping timer.")
                 self.timer.stop() # Stop further attempts if sct died
                 self.running = False # Update state
             return

        try:
            # Check thread affinity (for debugging, can be removed later)
            # current_thread = QThread.currentThread()
            # logging.debug(f"Capture running in thread: {current_thread}")

            # Grab the screen
            sct_img = self.sct.grab(self.monitor)

            # Convert to PIL Image
            img = Image.frombytes("RGB", sct_img.size, sct_img.bgra, "raw", "BGRX")

            # Encode as JPEG in memory
            buffer = io.BytesIO()
            img.save(buffer, format="JPEG", quality=SHARE_QUALITY)
            jpeg_bytes = buffer.getvalue()

            # Encode bytes to Base64 string
            base64_string = base64.b64encode(jpeg_bytes).decode('utf-8')

            # Emit the string
            self.send_frame_signal.emit(base64_string)

        # --- Catch AttributeError specifically ---
        except AttributeError as ae:
             # This is the error we were seeing
             logging.error(f"AttributeError during screen capture: {ae}. Stopping capture.")
             self.error_signal.emit("Screen capture failed due to internal error.")
             self.stop() # Stop gracefully
        # --- End Catch ---
        except Exception as e:
            # Log other errors but maybe don't stop immediately unless severe
            if self.running:
                logging.error(f"Error during screen capture loop: {e}")
                # Consider stopping if errors persist
                # self.error_signal.emit(f"Capture error: {e}")
                # self.stop()