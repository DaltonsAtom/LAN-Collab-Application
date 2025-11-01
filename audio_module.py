"""
Audio conferencing module for the LAN Collaboration Suite.

This module contains the AudioHandler, which runs in its own QThread
on the client side. It manages:
- Capturing audio from the microphone via PyAudio.
- Sending audio packets to the server.
- Receiving audio packets from other clients.
- Buffering audio for each user to handle jitter.
- Mixing all incoming audio streams locally.
- Playing the final mixed audio to the speakers.
"""

import pyaudio
import audioop
import threading
import queue
import logging
import struct
from collections import defaultdict
from PyQt5.QtCore import QObject, pyqtSignal, pyqtSlot

from config import AUDIO_RATE, AUDIO_CHANNELS, AUDIO_FORMAT, AUDIO_CHUNK, ENCODING

# PyAudio format mapping
PYAUDIO_FORMAT = pyaudio.paInt16
SAMPLE_WIDTH = 2  # 16-bit PCM = 2 bytes
SILENCE = b'\x00' * (AUDIO_CHUNK * AUDIO_CHANNELS * SAMPLE_WIDTH)

# Packet type identifier
AUDIO_PACKET_TYPE = b'\x01'


class AudioHandler(QObject):
    """
    Manages all client-side audio I/O in a dedicated QThread.
    """

    # Signal to send data to the ClientCore's UDP socket
    send_udp_signal = pyqtSignal(bytes)
    error_signal = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self.p_audio = None
        self.input_stream = None
        self.output_stream = None

        # Thread-safe queues for buffering audio from other users
        # { 'username': queue.Queue() }
        self.audio_buffers = defaultdict(queue.Queue)

        self.playback_thread = None
        self.running = False
        self.my_username = ""

    @pyqtSlot(str)
    def start(self, username):
        """Initializes and starts audio streams and playback."""
        if self.running:
            return

        logging.info("Starting audio module...")
        self.my_username = username
        self.running = True

        try:
            self.p_audio = pyaudio.PyAudio()

            # --- Input Stream (Capture) ---
            self.input_stream = self.p_audio.open(
                format=PYAUDIO_FORMAT,
                channels=AUDIO_CHANNELS,
                rate=AUDIO_RATE,
                input=True,
                frames_per_buffer=AUDIO_CHUNK,
                stream_callback=self._capture_callback
            )

            # --- Output Stream (Playback) ---
            self.output_stream = self.p_audio.open(
                format=PYAUDIO_FORMAT,
                channels=AUDIO_CHANNELS,
                rate=AUDIO_RATE,
                output=True,
                frames_per_buffer=AUDIO_CHUNK
            )

            # Start a separate Python thread for the playback loop
            # This is critical because stream.write() is blocking
            self.playback_thread = threading.Thread(target=self._playback_loop, daemon=True)
            self.playback_thread.start()

            self.input_stream.start_stream()
            self.output_stream.start_stream()
            logging.info("Audio streams started.")

        except Exception as e:
            logging.error(f"Failed to initialize PyAudio: {e}")
            self.error_signal.emit(f"Failed to start audio: {e}")
            self.stop()

    @pyqtSlot()
    def stop(self):
        """Stops all audio streams and cleans up."""
        if not self.running:
            return

        logging.info("Stopping audio module...")
        self.running = False

        if self.playback_thread:
            self.playback_thread.join(timeout=1)

        if self.input_stream:
            self.input_stream.stop_stream()
            self.input_stream.close()

        if self.output_stream:
            self.output_stream.stop_stream()
            self.output_stream.close()

        if self.p_audio:
            self.p_audio.terminate()

        self.audio_buffers.clear()
        logging.info("Audio module stopped.")

    def _capture_callback(self, in_data, frame_count, time_info, status):
        """
        Callback from PyAudio input stream. Runs in a separate thread.
        """
        # Prepend the audio packet type (0x01)
        packet = AUDIO_PACKET_TYPE + in_data
        self.send_udp_signal.emit(packet)
        return (None, pyaudio.paContinue)

    def _playback_loop(self):
        """
        Runs in its own thread, constantly mixing and playing audio.
        """
        while self.running:
            try:
                mixed_chunk = self._get_mixed_chunk()
                self.output_stream.write(mixed_chunk)
            except (IOError, AttributeError) as e:
                # This can happen during shutdown
                if self.running:
                    logging.warning(f"Audio playback error: {e}")
                break

    def _get_mixed_chunk(self):
        """
        Mixes one chunk of audio from all available buffers.
        """
        final_mix = SILENCE

        # Iterate over a copy in case the dict changes
        try:
            buffers = list(self.audio_buffers.items())
        except RuntimeError:
            return SILENCE  # Dict changed during iteration, skip

        for username, buf in buffers:
            try:
                # Get a chunk from this user's buffer
                chunk = buf.get_nowait()
            except queue.Empty:
                # No audio from this user, use silence
                chunk = SILENCE

            # Mix it in
            final_mix = audioop.add(final_mix, chunk, SAMPLE_WIDTH)

        return final_mix

    @pyqtSlot(bytes)
    def process_incoming_packet(self, data):
        """
        Slot to receive a raw UDP packet from ClientCore.
        """
        if not self.running:
            return

        try:
            packet_type = data[0:1]

            if packet_type == AUDIO_PACKET_TYPE:
                # --- Parse the header added by the server ---
                # 1 byte for username length
                username_len = struct.unpack('B', data[1:2])[0]

                # N bytes for username
                username_end = 2 + username_len
                username = data[2:username_end].decode(ENCODING)

                # The rest is audio
                audio_chunk = data[username_end:]

                # Add to the correct buffer
                if username != self.my_username:
                    self.audio_buffers[username].put(audio_chunk)

        except (IndexError, struct.error, UnicodeDecodeError) as e:
            logging.warning(f"Received malformed audio packet: {e}")

    @pyqtSlot(str)
    def remove_user(self, username):
        """
        Slot to clear the buffer for a user who disconnected.
        """
        if username in self.audio_buffers:
            del self.audio_buffers[username]
            logging.info(f"Removed audio buffer for {username}")