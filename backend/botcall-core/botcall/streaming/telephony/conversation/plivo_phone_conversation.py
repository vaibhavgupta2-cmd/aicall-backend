import asyncio
import base64
import json
import math
import os
import threading
from enum import Enum
from time import time
from typing import AsyncGenerator, Optional

from fastapi import WebSocket
from loguru import logger
from botcall.streaming.agent.abstract_factory import AbstractAgentFactory
from botcall.streaming.models.agent import AgentConfig
from botcall.streaming.models.events import PhoneCallConnectedEvent, PhoneCallEndedEvent,PhoneCallTransferedEvent
from botcall.streaming.models.synthesizer import SynthesizerConfig
from botcall.streaming.models.telephony import PhoneCallDirection, PlivoConfig
from botcall.streaming.models.transcriber import TranscriberConfig
from botcall.streaming.models.transcript import Message
from botcall.streaming.output_device.plivo_output_device import PlivoOutputDevice
from botcall.streaming.synthesizer.abstract_factory import AbstractSynthesizerFactory
from botcall.streaming.synthesizer.base_synthesizer import SynthesisResult
from botcall.streaming.synthesizer.input_streaming_synthesizer import InputStreamingSynthesizer
from botcall.streaming.telephony.client.plivo_client import PlivoClient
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
from botcall.streaming.utils.state_manager import PlivoPhoneConversationStateManager


class PlivoPhoneConversationWebsocketAction(Enum):
    CLOSE_WEBSOCKET = 1
    TRANSFERED = 2



class PlivoPhoneConversation(AbstractPhoneConversation[PlivoOutputDevice]):
    telephony_provider = "plivo"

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
        plivo_sid: str,
        agent_factory: AbstractAgentFactory,
        transcriber_factory: AbstractTranscriberFactory,
        synthesizer_factory: AbstractSynthesizerFactory,
        plivo_config: Optional[PlivoConfig] = None,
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
            output_device=PlivoOutputDevice(),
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
        self.mark_message_queue: MarkMessageQueue = MarkMessageQueue()
        self.config_manager = config_manager
        self.plivo_config = plivo_config or PlivoConfig(
            auth_id=os.environ["PLIVO_AUTH_ID"],
            auth_token=os.environ["PLVIO_AUTH_TOKEN"],
        )
        self.telephony_client = PlivoClient(
            base_url=self.base_url, maybe_plivo_config=self.plivo_config
        )
        self.plivo_sid = plivo_sid
        self.record_call = record_call
        self._start_time = time()

    def create_state_manager(self) -> PlivoPhoneConversationStateManager:
        return PlivoPhoneConversationStateManager(self)

    async def attach_ws_and_start(self, ws: WebSocket):
        await ws.receive()
        super().attach_ws(ws)

        # await self._wait_for_plivo_start(ws)
        await self.start()
        self.events_manager.publish_event(
            PhoneCallConnectedEvent(
                conversation_id=self.id,
                to_phone_number=self.to_phone,
                from_phone_number=self.from_phone,
                call_uuid=self.plivo_sid,
                provider="plivo",
            )
        )
        transfered = False
        while self.active:
            try:
                message = await ws.receive_text()
                response = await self._handle_ws_message(message)
                if response == PlivoPhoneConversationWebsocketAction.CLOSE_WEBSOCKET:
                    await ws.close(code=1000, reason=None)
                    break
                elif response == PlivoPhoneConversationWebsocketAction.TRANSFERED:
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

    # async def _wait_for_plivo_start(self, ws: WebSocket):
    #     assert isinstance(self.output_device, PlivoOutputDevice)
    #     while True:
    #         message = await ws.receive_text()
    #         if not message:
    #             continue
    #         data = json.loads(message)
    #         if data["event"] == "start":
    #             logger.debug(f"Media WS: Received event '{data['event']}': {message}")
    #             self.output_device.stream_sid = data["start"]["streamId"]
    #             break

    async def _handle_ws_message(self, message) -> Optional[PlivoPhoneConversationWebsocketAction]:
        if message is None:
            return PlivoPhoneConversationWebsocketAction.CLOSE_WEBSOCKET

        data = json.loads(message)
        if data["event"] == "media":
            media = data["media"]
            chunk = base64.b64decode(media["payload"])
            self.receive_audio(chunk)
        elif data["event"] == "stop":
            logger.debug(f"Media WS: Received event 'stop': {message}")
            logger.debug("Stopping...")
            # assuming stop will always be called when transfer call occurs
            return PlivoPhoneConversationWebsocketAction.TRANSFERED
        return None

    async def terminate(self, transfer=False):
        total_seconds = math.floor(time() - self._start_time)

        if not transfer:
            self.events_manager.publish_event(
                PhoneCallEndedEvent(conversation_id=self.id, conversation_minutes=total_seconds / 60,provider="plivo")
            )

            await self.telephony_client.end_call(self.plivo_sid)
        else:
            self.events_manager.publish_event(
                PhoneCallTransferedEvent(conversation_id=self.id, provider="plivo")
            )

        return await super().terminate(publish=False)

