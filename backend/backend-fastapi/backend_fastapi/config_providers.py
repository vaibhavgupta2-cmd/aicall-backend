import os
import json
import base64
import sys
from loguru import logger
from py_types import LLMType, STTType, TTSType, Actions, QueryParam,TAgent
from botcall.streaming.models.agent import (
    ChatGPTAgentConfig,
    LangchainAgentConfig,
    AzureOpenAIConfig,
    FillerAudioConfig
)
from botcall.streaming.models.audio import AudioEncoding
from botcall.streaming.models.message import BaseMessage
from botcall.streaming.models.synthesizer import (
    AzureSynthesizerConfig,
    ElevenLabsSynthesizerConfig,
    GTTSSynthesizerConfig,
    NeetsSynthesizerConfig,
    SmallestSynthesizerConfig,
)
from botcall.streaming.models.transcriber import (
    AzureTranscriberConfig,
    DeepgramTranscriberConfig,
)
from botcall.streaming.transcriber.deepgram_transcriber import DeepgramEndpointingConfig
from botcall.streaming.action.end_conversation import EndConversationbotcallActionConfig
from botcall.streaming.action.transfer_call import TransferCallbotcallActionConfig
from botcall.streaming.action.execute_external_action import ExecuteExternalActionbotcallActionConfig

from botcall.streaming.models.telephony import PlivoConfig, PlivoCallConfig



def create_schema_from_query_params(query_params: list[QueryParam]):
    schema = {
        "type": "object",
        "properties": {},
        "required": [],
    }
    try:
        for param in query_params:
            schema["properties"][param.param] = {
                "type": param.type.value,
                "description": param.description,
            }
            if param.required:
                schema["required"].append(param.param)
            
    except Exception as e:
        logger.error(f"Error creating schema from query params: {e}")
        raise e
    return json.dumps(schema)


def get_llm_config(name: LLMType, actions:Actions, **kwargs,):
    
    parsedActions: list[ExecuteExternalActionbotcallActionConfig] = []
    if actions:
        try:
            if actions.externalFunctions:
                for action in actions.externalFunctions:
                    config = ExecuteExternalActionbotcallActionConfig(
                        name = action.functionName, # add the name of the external action
                        description = action.description, # add a description of the external action
                        url = action.apiUrl, # add the URL of the external action
                        speak_on_send = action.speak_on_send, # add if the response of the external action should be spoken
                        speak_on_receive = action.speak_on_receive, # add if the request of the external action should be spoken
                        input_schema = create_schema_from_query_params(action.queryParams), # add body payload to be sent to the external action
                        signature_secret = base64.b64encode(os.urandom(32)).decode(),
                        method = action.method, # add the method of the external action
                    )
                    parsedActions += [
                        config
                    ]
            if actions.endCall:
                parsedActions += [
                    EndConversationbotcallActionConfig()
                ]
            if actions.transferCall.transferCall:
                parsedActions += [
                    TransferCallbotcallActionConfig(
                        phone_number=actions.transferCall.phone,
                    )
                ]
            # print traceback
        except Exception as e:
            exc_type, exc_obj, exc_tb = sys.exc_info()
            fname = os.path.split(exc_tb.tb_frame.f_code.co_filename)[1]
            logger.error(f"Error parsing actions: {e} in {fname} at line {exc_tb.tb_lineno}")
            
            raise e


    if name.value == LLMType.LLAMA70B.value:
        
        return LangchainAgentConfig(
            **kwargs, model_name="llama3-70b-8192", provider="groq",
            actions=parsedActions if parsedActions else None,
        )
    elif name.value == LLMType.CHATGPT.value:
        return ChatGPTAgentConfig(
            **kwargs, model_name="gpt-3.5-turbo-1106", use_backchannels=False,
            actions=parsedActions if parsedActions else None,
        )
    elif name.value == LLMType.CHATGPT4O.value:
        return ChatGPTAgentConfig(
            **kwargs, model_name="gpt-4o", use_backchannels=False,
            actions=parsedActions if parsedActions else None,
        )
    elif name.value == LLMType.CHATGPT41MINI.value:
        return ChatGPTAgentConfig(
            **kwargs, model_name="gpt-4.1-mini-2025-04-14", use_backchannels=False,
            actions=parsedActions if parsedActions else None,
        )
    elif name.value == LLMType.CHATGPT41.value:
        return ChatGPTAgentConfig(
            **kwargs, model_name="gpt-4.1-2025-04-14", use_backchannels=False,
            actions=parsedActions if parsedActions else None,
        )
    elif name.value == LLMType.AZUREOPENAI.value:
        return ChatGPTAgentConfig(
            **kwargs, use_backchannels=False , azure_params=AzureOpenAIConfig(
                base_url=os.environ["AZURE_OPENAI_ENDPOINT"],
                api_key=os.environ["AZURE_OPENAI_API_KEY"],
                api_version=os.environ["AZURE_OPENAI_API_VERSION"],
                deployment_name=os.environ["AZURE_OPENAI_DEPLOYMENT_NAME"],
                region=os.environ["AZURE_OPENAI_REGION"],
                openai_model_name="gpt-3.5-turbo",
            ),  
            actions=parsedActions if parsedActions else [],
        )
    else:
        raise ValueError(f"Unknown LLM type: {name}")


def get_tts_config(name: TTSType, tts_voice: str, modelId:str=None,**kwargs):
    if name.value == "GTTS":
        return GTTSSynthesizerConfig.from_telephone_output_device(**kwargs)
    elif name.value == TTSType.NEETS.value:
        return NeetsSynthesizerConfig.from_telephone_output_device(
            **kwargs, voice_id=tts_voice
        )
    elif name.value == TTSType.ELEVENLABS.value:
        return ElevenLabsSynthesizerConfig.from_telephone_output_device(
            **kwargs,
            api_key=os.getenv("ELEVENLABS_API_KEY"),
            # experimental_websocket=True,
            experimental_streaming=True,
            voice_id=tts_voice,
            model_id=modelId
        )
    elif name.value == TTSType.SMALLESTAI.value:
        return SmallestSynthesizerConfig.from_telephone_output_device(
            **kwargs, api_key=os.getenv("SMALLEST_AI"), voice_id=tts_voice, model_id=modelId
        )
    elif name.value == TTSType.AZURE.value:
        return AzureSynthesizerConfig.from_telephone_output_device(
            **kwargs,
            language_code="-".join(tts_voice.split("-")[:2]),
            voice_name=tts_voice,
        )


def get_stt_config(stt_type: STTType, stt_language_id: str):
    if stt_type.value == STTType.AZURE.value:
        return AzureTranscriberConfig(
            sampling_rate=8000,
            audio_encoding=AudioEncoding.LINEAR16,
            chunk_size=20 * 160,
            min_interrupt_confidence=0.7,
            language=stt_language_id,
        )
    elif stt_type.value == STTType.DEEPGRAM.value:
        endpointing_config = DeepgramEndpointingConfig()
        endpointing_config.use_single_utterance_endpointing_for_first_utterance = True

        return DeepgramTranscriberConfig(
            language=stt_language_id,
            model="nova-2",
            endpointing_config=endpointing_config,
            audio_encoding=AudioEncoding.LINEAR16,
            sampling_rate=8000,
            chunk_size=20 * 160,
        )

def get_inbound_config(agent: TAgent, from_phone: str, to_phone: str, plivo_sid) -> PlivoCallConfig:
    call_config = PlivoCallConfig(
        agent_config=get_llm_config(
            name=agent.llmType,
            initial_message=BaseMessage(text=agent.initialMessage),
            prompt_preamble=agent.promptTemplate,
            generate_responses=True,
            send_filler_audio=FillerAudioConfig(
                use_phrases=True, use_typing_noise=False, silence_threshold_seconds=1,lang=agent.fillerWords
            ) if agent.fillerWords != "NONE" else False,
            end_conversation_on_goodbye=True,
            allowed_idle_time_seconds=agent.idleTimeout,
            actions=agent.actions,
        ),
        transcriber_config=get_stt_config(agent.sttType, agent.sttLanguageId),
        synthesizer_config=get_tts_config(agent.ttsType, agent.ttsVoice,agent.modelId),
        plivo_config=PlivoConfig(
            auth_id=os.environ["PLIVO_AUTH_ID"],
            auth_token=os.environ["PLIVO_AUTH_TOKEN"],
        ),
        plivo_sid=plivo_sid,
        from_phone=from_phone,
        to_phone=to_phone,
        direction="inbound",
        ambient_noise=agent.bgNoise,
    )

    return call_config