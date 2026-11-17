import logging

# Reuse Uvicorn's configured handler so local and Docker runs use the same
# timestamp, level, and output destination as the web server.
logger = logging.getLogger("uvicorn.error")
