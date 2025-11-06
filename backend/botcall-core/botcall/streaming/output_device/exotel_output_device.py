from __future__ import annotations
import asyncio
import base64
import json
from typing import Optional
import audioop
from pydub import AudioSegment
from io import BytesIO
from fastapi import WebSocket
from fastapi.websockets import WebSocketState
from loguru import logger
from botcall.streaming.output_device.base_output_device import BaseOutputDevice
from botcall.streaming.telephony.constants import DEFAULT_AUDIO_ENCODING, DEFAULT_SAMPLING_RATE,VONAGE_AUDIO_ENCODING,VONAGE_SAMPLING_RATE
from botcall.streaming.utils.create_task import asyncio_create_task_with_done_error_log
 
 
class ExotelOutputDevice(BaseOutputDevice):
     def __init__(self, ws: Optional[WebSocket] = None, stream_sid: Optional[str] = None):
         super().__init__(sampling_rate=DEFAULT_SAMPLING_RATE, audio_encoding=DEFAULT_AUDIO_ENCODING)
         self.ws = ws
         self.stream_sid = stream_sid
         self.active = True
         self.queue: asyncio.Queue[bytes] = asyncio.Queue()
         self.process_task = asyncio_create_task_with_done_error_log(self.process())
 
     async def process(self):
         while self.active:
             try:
                 # Get the raw audio chunk from the queue
                 chunk = await self.queue.get()
                 
                 # If WebSocket is disconnected, stop processing
                 if self.ws is None or self.ws.application_state == WebSocketState.DISCONNECTED:
                     logger.warning("WebSocket is disconnected. Cannot send message.")
                     break
                 
                 # Check for stream_sid
                 if self.stream_sid is None:
                     logger.warning("Stream SID is None. Cannot send media message.")
                     continue
                 
                 # Create message
                 encoded_payload = base64.b64encode(chunk).decode("utf-8")
                 message = json.dumps({
                     'event': 'media',
                     'stream_sid': self.stream_sid,
                     'media': {
                         'payload': encoded_payload
                     }
                 })
                 
                 # Send the message
                 await self.ws.send_text(message)
                 # await asyncio.sleep(0.1)  # 20ms delay
                 
             except Exception as e:
                 logger.error(f"Error sending message via WebSocket: {e}")
 
     def consume_nonblocking(self, chunk: bytes):
         if not self.active or self.stream_sid is None:
             return
         
         pcm_16bit = audioop.ulaw2lin(chunk, 2)
         if len(pcm_16bit) == 0:
             print("Empty PCM data after conversion")
             return
         segment = AudioSegment(
                     data=pcm_16bit,
                     sample_width=2,
                     frame_rate=16000,  # or replace with actual sample rate of the original mulaw
                     channels=1
                 )
         
         segment_8k = segment.set_frame_rate(16000)
 
     # Step 3: Export as raw bytes (16-bit PCM)
         pcm_8k = segment_8k.raw_data
         
         self.queue.put_nowait(pcm_8k)
 
     # Simplified mark message sending methods
     def send_chunk_finished_mark(self, utterance_id, chunk_idx):
         if not self.active or self.stream_sid is None or self.ws is None:
             return
         try:
             mark_message = {
                 "event": "mark",
                 "stream_sid": self.stream_sid,
                 "mark": {
                     "name": f"chunk-{utterance_id}-{chunk_idx}"
                 }
             }
             self.ws.send_text(json.dumps(mark_message))
         except Exception as e:
             logger.error(f"Error sending mark message: {e}")
 
     def send_utterance_finished_mark(self, utterance_id):
         if not self.active or self.stream_sid is None or self.ws is None:
             return
         try:
             mark_message = {
                 "event": "mark",
                 "stream_sid": self.stream_sid,
                 "mark": {
                     "name": f"utterance-{utterance_id}"
                 }
             }
             self.ws.send_text(json.dumps(mark_message))
         except Exception as e:
             logger.error(f"Error sending utterance mark message: {e}")
 
     def send_clear_message(self):
         if not self.active or self.stream_sid is None or self.ws is None:
             return
         try:
             clear_message = {
                 "event": "clear",
                 "stream_sid": self.stream_sid
             }
             self.ws.send_text(json.dumps(clear_message))
         except Exception as e:
             logger.error(f"Error sending clear message: {e}")
 
     async def terminate(self):
         logger.debug("Terminating Exotel output device")
         self.active = False
         if self.process_task and not self.process_task.done():
             self.process_task.cancel()
             try:
                 await asyncio.wait_for(self.process_task, timeout=1.0)
             except (asyncio.CancelledError, asyncio.TimeoutError):
                 pass
         logger.debug("Exotel output device terminated")