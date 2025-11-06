from fastapi import WebSocket
from typing import Dict, Optional
import base64
from enum import Enum

from py_types import LLMType, STTType, TTSType, FILLERType
from botcall.streaming.models.agent import (
    FillerAudioConfig
)
from loguru import logger
from botcall.streaming.telephony.config_manager.redis_config_manager import (
    RedisConfigManager,
)
from botcall.streaming.models.audio import AudioEncoding
from botcall.streaming.streaming_conversation import StreamingConversation
from botcall.streaming.transcriber.deepgram_transcriber import DeepgramEndpointingConfig
from botcall.streaming.transcriber.default_factory import DefaultTranscriberFactory
from botcall.streaming.agent.default_factory import DefaultAgentFactory
from botcall.streaming.synthesizer.default_factory import DefaultSynthesizerFactory
from botcall.streaming.models.message import BaseMessage
from botcall.streaming.output_device.websocket_output_device import WebsocketOutputDevice
from botcall.streaming.telephony.config_manager.base_config_manager import BaseConfigManager
from backend_fastapi.outbound_call import get_llm_config, get_stt_config, get_tts_config
from botcall.streaming.agent.speller_agent import SpellerAgentFactory

transcriber_factory = DefaultTranscriberFactory()
agent_factory = SpellerAgentFactory()
synthesizer_factory = DefaultSynthesizerFactory()


class WebSocketMessageType(str, Enum):
    BASE = "websocket_base"
    START = "websocket_start"
    AUDIO = "websocket_audio"
    TRANSCRIPT = "websocket_transcript"
    READY = "websocket_ready"
    STOP = "websocket_stop"
    AUDIO_CONFIG_START = "websocket_audio_config_start"
    ERROR = "websocket_error",

class ConversationManager:
    def __init__(self):
        self.active_conversations: Dict[str, "ConversationHandler"] = {}

    async def create_conversation(self, client_id: str, websocket: WebSocket) -> "ConversationHandler":
        conversation = ConversationHandler(client_id, websocket)
        self.active_conversations[client_id] = [conversation , False]
        return conversation

    def get_conversation(self, client_id: str) -> Optional["ConversationHandler"]:
        return self.active_conversations.get(client_id)

    async def remove_conversation(self, client_id: str):
        if client_id in self.active_conversations:
            handler = self.active_conversations[client_id]
            await handler[0].conversation.terminate()
            del self.active_conversations[client_id]

class ConversationHandler:
    def __init__(self, client_id: str, websocket: WebSocket):
        self.client_id = client_id
        self.websocket = websocket
        self.conversation: Optional[StreamingConversation] = None
        
    async def initialize_services(self, config: dict):
        try:
            self.conversation = StreamingConversation(
                output_device=WebsocketOutputDevice(
                    self.websocket,
                    sampling_rate=8000,
                    audio_encoding=AudioEncoding.MULAW,
                ),
                transcriber=transcriber_factory.create_transcriber(
                    get_stt_config(STTType(config["stt_type"]), config["stt_language_id"])
                ),
                agent=agent_factory.create_agent(
                    get_llm_config(
                        name=LLMType(config["agent_config"]["llm_type"]),
                        initial_message=BaseMessage(text=config["agent_config"].get("initial_message", "")),
                        prompt_preamble=config["agent_config"].get("prompt_preamble", ""),
                        generate_responses=True,
                        send_filler_audio=FillerAudioConfig(
                            use_phrases=True,
                            use_typing_noise=False,
                            silence_threshold_seconds=1,
                            lang=FILLERType(config["agent_config"].get("filler_type"))
                        ),
                        actions=config["agent_config"].get("actions", None),
                        allowed_idle_time_seconds=config["agent_config"].get("idleTimeout", 0),
                    ),
                    provider="websocket"
                ),
                synthesizer=synthesizer_factory.create_synthesizer(
                    get_tts_config(TTSType(config["tts_type"]), config["tts_voice"], config.get("modelId", None))
                ),
                ambient_noise=config["agent_config"].get("bgNoise", False),
                
            )
            
            # Start the conversation
            await self.conversation.start(
                mark_ready=lambda: self.send_audio_config()
            )

            
        except Exception as e:
            logger.error(f"Error initializing services: {e}")
            await self.websocket.send_json({
                "type": WebSocketMessageType.ERROR.value,
                "error": f"Failed to initialize services: {str(e)}"
            })
            raise

    async def send_audio_config(self):
        await self.websocket.send_json({
            "type": WebSocketMessageType.AUDIO_CONFIG_START.value,
            "input_audio_config": {
                "format": "mulaw",
                "sample_rate": 8000
            },
            "output_audio_config": {
                "format": "mulaw",
                "sample_rate": 8000
            },
        })

    async def process_audio(self, audio_data: str):
        if not self.conversation:
            logger.error("Conversation not initialized")
            await self.websocket.send_json({
                "type": WebSocketMessageType.ERROR.value,
                "error": "Conversation not initialized"
            })
            return
        
        try:
            # Decode base64 audio data
            decoded_audio = base64.b64decode(audio_data)
            # Process the audio
            self.conversation.receive_audio(decoded_audio)
            
        except Exception as e:
            logger.error(f"Error processing audio: {e}")
            await self.websocket.send_json({
                "type": WebSocketMessageType.ERROR.value,
                "error": f"Audio processing error: {str(e)}"
            })
    async def cleanup(self):
        """Clean up resources when conversation ends"""
        try:
            if self.conversation:
                await self.conversation.terminate()
                
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")