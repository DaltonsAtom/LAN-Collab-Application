"""
Configuration constants for the LAN Collaboration Application.
"""

# Server Configuration
SERVER_HOST = '0.0.0.0'  # Listen on all available interfaces
TCP_PORT = 5000         # Port for reliable TCP connections (control, chat, files)
UDP_PORT = 5001         # Port for real-time UDP streams (audio, video)

# Network Buffer Sizes
BUFFER_SIZE = 4096       # Default buffer size for TCP
UDP_CHUNK_SIZE = 65507   # Max UDP datagram size (minus headers)
FILE_CHUNK_SIZE = 65536  # 64KB chunks for file transfer

# Video Stream Configuration
VIDEO_RESOLUTION = (640, 480)
VIDEO_FPS = 20
VIDEO_QUALITY = 80       # JPEG quality (0-100)

# Audio Stream Configuration
AUDIO_FORMAT = 'int16'   # Sample format (PyAudio uses pyaudio.paInt16)
AUDIO_CHANNELS = 1       # Mono
AUDIO_RATE = 44100       # Sample rate (Hz)
AUDIO_CHUNK = 1024       # Samples per buffer

# General
MAX_FILE_SIZE_MB = 100
NETWORK_TIMEOUT = 5.0    # Socket timeout in seconds
ENCODING = 'utf-8'       # Text encoding

# --- Phase 3: File Sharing ---
SERVER_UPLOADS_DIR = "server_uploads"
CLIENT_DOWNLOADS_DIR = "client_downloads"