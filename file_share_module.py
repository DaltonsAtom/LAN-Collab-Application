"""
File sharing functionality, including the progress UI
and the dedicated transfer worker.
"""

import os
import socket
import logging
from PyQt5.QtWidgets import QDialog, QVBoxLayout, QLabel, QProgressBar, QMessageBox
from PyQt5.QtCore import QObject, pyqtSignal, pyqtSlot
from config import FILE_CHUNK_SIZE, NETWORK_TIMEOUT


class FileProgressDialog(QDialog):
    """
    A non-modal dialog to show the progress of a file transfer.
    """

    def __init__(self, title, text, parent=None):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setModal(False)  # Non-modal

        layout = QVBoxLayout()
        self.label = QLabel(text)
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)

        layout.addWidget(self.label)
        layout.addWidget(self.progress_bar)
        self.setLayout(layout)

    @pyqtSlot(int, int)
    def update_progress(self, current, total):
        """Updates the progress bar."""
        if total > 0:
            percent = int((current / total) * 100)
            self.progress_bar.setValue(percent)
        else:
            self.progress_bar.setValue(0)

    def set_text(self, text):
        self.label.setText(text)


class FileTransferWorker(QObject):
    """
    Worker object to handle a file transfer in a separate QThread.
    This uses standard blocking sockets, which is safe *because*
    it runs in its own thread, not blocking the GUI or network threads.
    """
    # Signals
    progress_update = pyqtSignal(int, int)  # current, total
    finished = pyqtSignal(str)  # success message
    error = pyqtSignal(str)  # error message

    def __init__(self, server_ip, port, filepath, expected_size, mode):
        super().__init__()
        if mode not in ('upload', 'download'):
            raise ValueError("Mode must be 'upload' or 'download'")

        self.server_ip = server_ip
        self.port = port
        self.filepath = filepath
        self.expected_size = expected_size
        self.mode = mode
        self.running = True

    @pyqtSlot()
    def run(self):
        """Main transfer logic. Connects and sends/receives data."""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(NETWORK_TIMEOUT)
            sock.connect((self.server_ip, self.port))

            if self.mode == 'upload':
                self.run_upload(sock)
            elif self.mode == 'download':
                self.run_download(sock)

        except socket.timeout:
            logging.error("File transfer socket timed out.")
            self.error.emit("Connection timed out. Please try again.")
        except socket.error as e:
            logging.error(f"File transfer socket error: {e}")
            self.error.emit(f"Network error: {e}")
        except Exception as e:
            logging.critical(f"Unhandled transfer error: {e}")
            self.error.emit(f"An unexpected error occurred: {e}")
        finally:
            if 'sock' in locals():
                sock.close()

    def run_upload(self, sock):
        """Logic for uploading a file."""
        try:
            with open(self.filepath, 'rb') as f:
                total_sent = 0
                while self.running:
                    chunk = f.read(FILE_CHUNK_SIZE)
                    if not chunk:
                        break  # End of file

                    sock.sendall(chunk)
                    total_sent += len(chunk)
                    self.progress_update.emit(total_sent, self.expected_size)

            if total_sent == self.expected_size:
                self.finished.emit("Upload complete.")
            else:
                self.error.emit("File size mismatch. Upload may be corrupt.")

        except FileNotFoundError:
            self.error.emit(f"File not found: {self.filepath}")

    def run_download(self, sock):
        """Logic for downloading a file."""
        try:
            with open(self.filepath, 'wb') as f:
                total_received = 0
                while self.running:
                    chunk = sock.recv(FILE_CHUNK_SIZE)
                    if not chunk:
                        break  # Server closed connection

                    f.write(chunk)
                    total_received += len(chunk)
                    self.progress_update.emit(total_received, self.expected_size)

            if total_received == self.expected_size:
                self.finished.emit(f"File saved to {self.filepath}")
            else:
                # This can happen if user cancels, don't show error
                if self.running:
                    self.error.emit("File size mismatch. Download may be corrupt.")

        except FileNotFoundError:  # Should be FileNotFoundError, but catch broader
            self.error.emit(f"Could not write to file: {self.filepath}")

    def stop(self):
        """Stops the transfer loop."""
        self.running = False