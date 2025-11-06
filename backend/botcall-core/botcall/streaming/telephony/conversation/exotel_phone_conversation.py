import asyncio
import base64
import json
import math
import os
import threading
from enum import Enum
from time import time
from typing import AsyncGenerator, Optional
import audioop
from pydub import AudioSegment
from fastapi import WebSocket
from loguru import logger
from botcall.streaming.agent.abstract_factory import AbstractAgentFactory
from botcall.streaming.models.agent import AgentConfig
from botcall.streaming.models.events import PhoneCallConnectedEvent, PhoneCallEndedEvent, PhoneCallTransferedEvent
from botcall.streaming.models.synthesizer import SynthesizerConfig
from botcall.streaming.models.telephony import PhoneCallDirection, ExotelConfig
from botcall.streaming.models.transcriber import TranscriberConfig
from botcall.streaming.models.transcript import Message
from botcall.streaming.output_device.exotel_output_device import ExotelOutputDevice
from botcall.streaming.synthesizer.abstract_factory import AbstractSynthesizerFactory
from botcall.streaming.synthesizer.base_synthesizer import SynthesisResult
from botcall.streaming.synthesizer.input_streaming_synthesizer import InputStreamingSynthesizer
from botcall.streaming.telephony.client.Exotel_client import ExotelClient
from botcall.streaming.telephony.config_manager.base_config_manager import BaseConfigManager
from botcall.streaming.telephony.conversation.abstract_phone_conversation import (
    AbstractPhoneConversation,
)
from botcall.streaming.telephony.conversation.mark_message_queue import (
    ChunkFinishedMarkMessage,
    MarkMessage,
    MarkMessageQueue,
    UtteranceFinishedMarkMessage,
)
from botcall.streaming.transcriber.abstract_factory import AbstractTranscriberFactory
from botcall.streaming.utils import create_utterance_id
from botcall.streaming.utils.create_task import asyncio_create_task_with_done_error_log
from botcall.streaming.utils.events_manager import EventsManager
from botcall.streaming.utils.state_manager import ExotelPhoneConversationStateManager


class ExotelPhoneConversationWebsocketAction(Enum):
    CLOSE_WEBSOCKET = 1
    TRANSFERED = 2


class ExotelPhoneConversation(AbstractPhoneConversation[ExotelOutputDevice]):
    telephony_provider = "exotel"

    def __init__(
        self,
        direction: PhoneCallDirection,
        from_phone: str,
        to_phone: str,
        base_url: str,
        config_manager: BaseConfigManager,
        agent_config: AgentConfig,
        transcriber_config: TranscriberConfig,
        synthesizer_config: SynthesizerConfig,
        exotel_sid: str,
        agent_factory: AbstractAgentFactory,
        transcriber_factory: AbstractTranscriberFactory,
        synthesizer_factory: AbstractSynthesizerFactory,
        exotel_config: Optional[ExotelConfig] = None,
        conversation_id: Optional[str] = None,
        events_manager: Optional[EventsManager] = None,
        record_call: bool = False,
        speed_coefficient: float = 1.0,
        noise_suppression: bool = False,  # is currently a no-op
        ambient_noise: bool = False,
    ):
        super().__init__(
            direction=direction,
            from_phone=from_phone,
            to_phone=to_phone,
            base_url=base_url,
            config_manager=config_manager,
            output_device=ExotelOutputDevice(),
            agent_config=agent_config,
            transcriber_config=transcriber_config,
            synthesizer_config=synthesizer_config,
            conversation_id=conversation_id,
            events_manager=events_manager,
            transcriber_factory=transcriber_factory,
            agent_factory=agent_factory,
            synthesizer_factory=synthesizer_factory,
            speed_coefficient=speed_coefficient,
            ambient_noise=ambient_noise,
        )
        self.conversation_id = conversation_id
        self.mark_message_queue: MarkMessageQueue = MarkMessageQueue()
        self.config_manager = config_manager
        self.exotel_config = exotel_config or ExotelConfig(
            auth_id=os.environ["EXOTEL_API_KEY"],
            auth_token=os.environ["EXOTEL_API_TOKEN"],
            account_app_id=os.environ["EXOTEL_APP_ID"],
            account_sid=os.environ["EXOTEL_SID"],
            subdomain=os.environ["EXOTEL_SUBDOMAIN"],
        )
        self.telephony_client = ExotelClient(
            base_url=self.base_url, maybe_exotel_config=self.exotel_config
        )
        self.exotel_sid = exotel_sid
        self.record_call = record_call
        self._start_time = time()
        self.sequence_number = 0
        self.ws = None

    def create_state_manager(self) -> ExotelPhoneConversationStateManager:
        return ExotelPhoneConversationStateManager(self)

    async def attach_ws_and_start(self, ws: WebSocket):
        # await ws.accept()
        super().attach_ws(ws)
        self.ws = ws

        await self._wait_for_exotel_start(ws)
        await self.start()
        self.events_manager.publish_event(
            PhoneCallConnectedEvent(
                conversation_id=self.id,
                to_phone_number=self.to_phone,
                from_phone_number=self.from_phone,
                call_uuid=self.exotel_sid,
                provider="exotel"
            )
        )
        transfered = False
        while self.active:
            try:
                message = await ws.receive_text()
                response = await self._handle_ws_message(message)
                if response == ExotelPhoneConversationWebsocketAction.CLOSE_WEBSOCKET:
                    await ws.close(code=1000, reason=None)
                    break
                elif response == ExotelPhoneConversationWebsocketAction.TRANSFERED:
                    transfered = True
                    break
            except Exception as e:
                logger.error(f"Error handling message: {e}")
                # logger.error(f"Message: {message}")
                break

        await self.terminate(transfered)
        try:
            await ws.close()
        except:
            pass

    async def _wait_for_exotel_start(self, ws: WebSocket):
        """Wait for the Exotel 'start' event before proceeding."""
        assert isinstance(self.output_device, ExotelOutputDevice)
        
        # First, we should receive 'connected' event
        while True:
            message = await ws.receive_text()
            if not message:
                continue
            data = json.loads(message)
            if data["event"] == "connected":
                logger.debug(f"Media WS: Received event '{data['event']}'")
                break
        
        # Then, we should receive 'start' event
        while True:
            message = await ws.receive_text()
            if not message:
                continue
            data = json.loads(message)
            if data["event"] == "start":
                logger.debug(f"Media WS: Received event '{data['event']}': {data}")
                self.output_device.stream_sid = data["stream_sid"]
                self.sequence_number = int(data["sequence_number"])
                break

    async def _handle_ws_message(self, message) -> Optional[ExotelPhoneConversationWebsocketAction]:
        if message is None:
            return ExotelPhoneConversationWebsocketAction.CLOSE_WEBSOCKET
        try:
            data = json.loads(message)
            
            # Track sequence numbers for validation
            if "sequence_number" in data:
                expected_seq = self.sequence_number+1
                if int(data["sequence_number"]) != expected_seq:
                    logger.warning(f"Sequence number mismatch. Expected {expected_seq}, got {data['sequence_number']}")
                self.sequence_number = int(data["sequence_number"])
                
            if data["event"] == "media":
                media = data["media"]
                chunk = base64.b64decode(media["payload"])
                self.receive_audio(chunk)
            elif data["event"] == "dtmf":
                # Handle DTMF input from the user
                logger.debug(f"Media WS: Received event 'dtmf': {message}")
                # Process DTMF input if needed
                pass
            elif data["event"] == "mark":
                # Handle mark events which indicate media processing stat
                mark_name = data["mark"]["name"]
                self.mark_message_queue.acknowledge_mark(mark_name)
            elif data["event"] == "stop":
                logger.debug(f"Media WS: Received event 'stop': {message}")
                reason = data["stop"]["reason"] if "reason" in data["stop"] else "unknown"
                logger.debug(f"Stopping due to: {reason}")
                
                if reason == "canceled or call ended":
                    return ExotelPhoneConversationWebsocketAction.CLOSE_WEBSOCKET
                else:
                    return ExotelPhoneConversationWebsocketAction.TRANSFERED
                    
            return None
        except json.JSONDecodeError as e:
            if isinstance(message, tuple) and len(message) == 2:
                code, reason = message
                logger.error(f"WebSocket closed with code {code}: {reason}")
                return ExotelPhoneConversationWebsocketAction.CLOSE_WEBSOCKET
            else:
                logger.error(f"Received invalid WebSocket message: {message}")
                return None
        except Exception as e:
            logger.error(f"Error processing WebSocket message: {e}")
            return None

    async def terminate(self, transfer=False):
        total_seconds = math.floor(time() - self._start_time)

        if not transfer:
            self.events_manager.publish_event(
                PhoneCallEndedEvent(conversation_id=self.id, conversation_minutes=total_seconds / 60, provider="exotel")
            )

            await self.telephony_client.end_call(self.exotel_sid)
        else:
            self.events_manager.publish_event(
                PhoneCallTransferedEvent(conversation_id=self.id, provider="exotel")
            )

        return await super().terminate(publish=False)