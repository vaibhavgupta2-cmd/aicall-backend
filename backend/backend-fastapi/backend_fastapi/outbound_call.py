import os
from py_types import LLMType, TTSType, Actions, FILLERType
from botcall.streaming.models.agent import (
    FillerAudioConfig,
)
from loguru import logger
from botcall.streaming.models.message import BaseMessage
from botcall.streaming.models.telephony import PlivoConfig,ExotelConfig
from botcall.streaming.telephony.config_manager.redis_config_manager import (
    RedisConfigManager,
)
from botcall.streaming.telephony.conversation.outbound_call import OutboundCall
from backend_fastapi.config_providers import get_llm_config, get_stt_config, get_tts_config

BASE_URL = os.environ["BASE_URL"]
async def make_call(
    call_id: str,
    to_phone: str,
    prompt_preamble: str,
    initial_message: str,
    llm_type: LLMType,
    tts_type: TTSType,
    tts_voice: str,
    stt_type: str,
    stt_language_id: str,
    filler_type: str,
    actions: Actions,
    ignore_utterance: bool,
    typing_noise: bool,
    idleTimeout:int,
    phone: str,
    modelId:str
):
    config_manager = RedisConfigManager()
    telephony_config=None
    if phone.startswith("+91"):
            telephony_config = PlivoConfig(
                auth_id=os.environ["PLIVO_AUTH_ID"],
                auth_token=os.environ["PLIVO_AUTH_TOKEN"],
            )
    else:
        telephony_config = ExotelConfig(
                auth_id=os.environ["EXOTEL_API_KEY"],
                auth_token=os.environ["EXOTEL_API_TOKEN"],
                account_app_id=os.environ["EXOTEL_APP_ID"],
                account_sid=os.environ["EXOTEL_SID"],
                subdomain=os.environ["EXOTEL_SUBDOMAIN"],
            )

    filler = FillerAudioConfig(
        use_phrases=True, use_typing_noise=False, silence_threshold_seconds=1,lang=filler_type
    ) if filler_type is not FILLERType.NONE else False

    logger.debug("Creating outbound call with ID: %s", call_id)
    outbound_call = OutboundCall(
        conversation_id=call_id,
        base_url=BASE_URL,
        to_phone=to_phone,
        from_phone=phone,
        config_manager=config_manager,
        agent_config=get_llm_config(
            name=llm_type,
            initial_message=BaseMessage(text=initial_message),
            prompt_preamble=prompt_preamble,
            generate_responses=True,
            send_filler_audio=filler,
            end_conversation_on_goodbye=True,
            allowed_idle_time_seconds=idleTimeout,
            actions=actions,
        ),
        telephony_config=telephony_config,
        transcriber_config=get_stt_config(stt_type, stt_language_id),
        synthesizer_config=get_tts_config(tts_type, tts_voice,modelId),
        ambient_noise=typing_noise,
    )
    logger.debug("Outbound call initialized with config: %s", outbound_call)
    await outbound_call.start()

