import abc
from functools import partial
from typing import List, Optional, Dict, Any
import urllib.parse
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
from datetime import datetime
import pytz
import time
import requests
from fastapi import APIRouter, Form, Request, Response
from loguru import logger
from pydantic.v1 import BaseModel, Field
from botcall.streaming.agent.abstract_factory import AbstractAgentFactory
from botcall.streaming.agent.default_factory import DefaultAgentFactory
from botcall.streaming.models.agent import AgentConfig
from botcall.streaming.models.events import RecordingEvent
from botcall.streaming.models.synthesizer import SynthesizerConfig
from botcall.streaming.models.telephony import (
    PlivoCallConfig,
    PlivoConfig,
    TwilioCallConfig,
    TwilioConfig,
    VonageCallConfig,
    VonageConfig,
)
from py_types.api.call import update_call
import os
from botcall.streaming.models.transcriber import TranscriberConfig
from botcall.streaming.synthesizer.abstract_factory import AbstractSynthesizerFactory
from botcall.streaming.synthesizer.default_factory import DefaultSynthesizerFactory
from botcall.streaming.telephony.client.abstract_telephony_client import AbstractTelephonyClient
from botcall.streaming.telephony.client.plivo_client import PlivoClient
from botcall.streaming.telephony.client.twilio_client import TwilioClient
from botcall.streaming.telephony.client.vonage_client import VonageClient
from botcall.streaming.telephony.config_manager.base_config_manager import BaseConfigManager
from botcall.streaming.telephony.server.router.calls import CallsRouter
from botcall.streaming.telephony.templater import get_connection_twiml, get_connection_plivoxml
from botcall.streaming.transcriber.abstract_factory import AbstractTranscriberFactory
from botcall.streaming.transcriber.default_factory import DefaultTranscriberFactory
from botcall.streaming.utils import create_conversation_id
from botcall.streaming.utils.events_manager import EventsManager


class AbstractInboundCallConfig(BaseModel, abc.ABC):
    url: str
    agent_config: AgentConfig
    transcriber_config: Optional[TranscriberConfig] = None
    synthesizer_config: Optional[SynthesizerConfig] = None


class TwilioInboundCallConfig(AbstractInboundCallConfig):
    twilio_config: TwilioConfig


class VonageInboundCallConfig(AbstractInboundCallConfig):
    vonage_config: VonageConfig


class PlivoInboundCallConfig(AbstractInboundCallConfig):
    plivo_config: PlivoConfig


class VonageAnswerRequest(BaseModel):
    to: str
    from_: str = Field(..., alias="from")
    uuid: str

AZURE_FUNCTION_URL = os.environ.get("AZURE_FUNCTION_URL")
EXOTEL_API_KEY = os.environ.get("EXOTEL_API_KEY")
EXOTEL_API_TOKEN = os.environ.get("EXOTEL_API_TOKEN")
EXOTEL_SID = os.environ.get("EXOTEL_SID")
EXOTEL_SUBDOMAIN = os.environ.get("EXOTEL_SUBDOMAIN")  # Default to Singapore cluster


def download_recording_to_azure(recording_url: str, call_id: str, custom_filename: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """
    Download recording to Azure Storage using the Azure Function
    
    Args:
        recording_url: The Exotel recording URL
        call_id: Your internal call ID
        custom_filename: Optional custom filename for the recording
        
    Returns:
        Dict with Azure Storage details if successful, None if failed
    """
    try:
        payload = {
            "recordingUrl": recording_url,
            "callId": call_id
        }
        
        if custom_filename:
            payload["customFileName"] = custom_filename
        
        logger.info(f"[{call_id}]: Sending recording to Azure Function for download")
        
        # Make POST request to Azure Function
        response = requests.post(
            AZURE_FUNCTION_URL,
            json=payload,
            timeout=300,  # 5 minutes timeout for large files
            headers={
                'Content-Type': 'application/json',
                # Add function key if using authLevel: 'function'
                # 'x-functions-key': 'your-function-key-here'
            }
        )
        
        if response.status_code == 200:
            result = response.json()
            if result.get('success'):
                logger.info(f"[{call_id}]: Recording successfully stored in Azure Storage")
                logger.info(f"[{call_id}]: Azure URL: {result['data']['blobUrl']}")
                logger.info(f"[{call_id}]: Filename: {result['data']['fileName']}")
                return result['data']
            else:
                logger.error(f"[{call_id}]: Azure Function returned success=false: {result}")
                return None
        else:
            logger.error(f"[{call_id}]: Azure Function returned status {response.status_code}: {response.text}")
            return None
            
    except requests.exceptions.Timeout:
        logger.error(f"[{call_id}]: Timeout downloading recording to Azure Storage")
        return None
    except requests.exceptions.RequestException as e:
        logger.error(f"[{call_id}]: Request error downloading recording to Azure: {e}")
        return None
    except Exception as e:
        logger.error(f"[{call_id}]: Unexpected error downloading recording to Azure: {e}")
        return None

def get_exotel_call_details(call_sid: str, recording_url_validity: int = 30) -> dict:
    """
    Fetch call details from Exotel API
    
    Args:
        call_sid: The Exotel call SID
        recording_url_validity: TTL for PreSignedRecordingUrl (5-60 minutes)
    
    Returns:
        dict: Call details from Exotel
    """
    url = f"https://{EXOTEL_API_KEY}:{EXOTEL_API_TOKEN}@{EXOTEL_SUBDOMAIN}/v1/Accounts/{EXOTEL_SID}/Calls/{call_sid}.json"
    
    # Add RecordingUrlValidity parameter if needed
    params = {"RecordingUrlValidity": recording_url_validity} if recording_url_validity else {}
    
    response = requests.get(url, params=params)
    response.raise_for_status()  # Raise exception for HTTP errors
    
    return response.json()


def extract_recording_url(call_details: dict) -> Optional[str]:
    """
    Extract recording URL from call details
    
    Args:
        call_details: Call details response from Exotel API
    
    Returns:
        str or None: Recording URL if available
    """
    try:
        # The exact path to the recording URL in the response might vary
        # Adjust this according to the actual response structure
        recording_url = call_details.get("Call", {}).get("RecordingUrl")
        return recording_url
    except (KeyError, AttributeError) as e:
        logger.error(f"Error extracting recording URL: {e}")
        return None


def set_exotel_recording_url(call_id: str, call_sid: str) -> None:
    """
    Wait 150 seconds, then fetch the recording URL from Exotel, 
    update the call record, and download to Azure Storage
         
    Args:
        call_id: Your internal call ID
        call_sid: Exotel call SID
    """
    try:
        # Wait for 150 seconds before fetching the recording URL
        logger.info(f"[{call_sid}]: Waiting 150 seconds before fetching recording URL")
        time.sleep(150)
                 
        # Fetch call details from Exotel
        logger.info(f"[{call_sid}]: Fetching call details from Exotel")
        call_details = get_exotel_call_details(call_sid)
                 
        # Extract recording URL
        recording_url = extract_recording_url(call_details)
                 
        if recording_url:
            # Update call with recording URL
            update_call(call_id, record_url=recording_url)
            logger.info(f"[{call_sid}]: Successfully set recording URL: {recording_url}")
            
            # Download recording to Azure Storage
            azure_result = download_recording_to_azure(
                recording_url=recording_url,
                call_id=call_id,
                custom_filename=f"call-{call_sid}-{call_id}.mp3"
            )
            
            if azure_result:
                logger.info(f"[{call_sid}]: Recording successfully archived to Azure Storage")
            else:
                logger.warning(f"[{call_sid}]: Failed to download recording to Azure Storage")
                
        else:
            logger.warning(f"[{call_sid}]: Recording URL not available yet")
            
    except Exception as e:
        logger.error(f"[{call_sid}]: Error setting recording URL: {e}")


class TelephonyServer:
    def __init__(
        self,
        base_url: str,
        config_manager: BaseConfigManager,
        inbound_call_configs: List[AbstractInboundCallConfig] = [],
        transcriber_factory: AbstractTranscriberFactory = DefaultTranscriberFactory(),
        agent_factory: AbstractAgentFactory = DefaultAgentFactory(),
        synthesizer_factory: AbstractSynthesizerFactory = DefaultSynthesizerFactory(),
        events_manager: Optional[EventsManager] = None,
    ):
        self.base_url = base_url
        self.router = APIRouter()
        self.config_manager = config_manager
        self.events_manager = events_manager
        
        # Initialize background executor for recording tasks
        self.executor = ThreadPoolExecutor(
            max_workers=10, 
            thread_name_prefix="recording_processor"
        )
        
        self.router.include_router(
            CallsRouter(
                base_url=base_url,
                config_manager=self.config_manager,
                transcriber_factory=transcriber_factory,
                agent_factory=agent_factory,
                synthesizer_factory=synthesizer_factory,
                events_manager=self.events_manager,
            ).get_router()
        )
        
        for config in inbound_call_configs:
            self.router.add_api_route(
                config.url,
                self.create_inbound_route(inbound_call_config=config),
                methods=["POST"],
            )
            
        # vonage requires an events endpoint
        self.router.add_api_route("/events", self.events, methods=["GET", "POST"])
        logger.info(f"Set up events endpoint at https://{self.base_url}/events")

        self.router.add_api_route(
            "/recordings/{conversation_id}", self.recordings, methods=["GET", "POST"]
        )
        logger.info(
            f"Set up recordings endpoint at https://{self.base_url}/recordings/{{conversation_id}}"
        )

        self.router.add_api_route("/plivo_xml", self.plivo_xml_route, methods=["GET", "POST"])
        logger.info(f"Set up Plivo XML relay endpoint at https://{self.base_url}/plivo_xml")

    async def plivo_xml_route(self, request: Request, xml: str):
        return Response(content=xml, media_type="application/xml")

    def events(self, request: Request):
        return Response()

    def process_recording_background(self, conversation_id: str, call_sid: str, recording_url: Optional[str], 
                                   status: str, date_updated: Optional[str]):
        """
        Process recording in background thread to avoid blocking main thread
        """
        try:
            logger.info(f"[Background] Processing recording for call_sid: {call_sid}")
            
            if date_updated and status == "completed":
                try:
                    # Parse the date_updated timestamp (assuming it's in IST)
                    date_obj = datetime.strptime(date_updated, "%Y-%m-%d %H:%M:%S")
                    
                    ist_timezone = pytz.timezone('Asia/Kolkata')
                    date_obj = ist_timezone.localize(date_obj)
                    
                    logger.info(f"[Background] date Time: {date_obj}")
                    
                    # Get current IST time
                    current_ist = datetime.now(ist_timezone)
                    logger.info(f"[Background] Current IST Time: {current_ist}")
                    
                    time_diff = current_ist - date_obj
                    logger.info(f"[Background] Time difference: {time_diff}")
                    
                    # Check if recording is within valid time window (2 minutes)
                    if time_diff.total_seconds() <= 120:
                        logger.info("[Background] Recording is within valid time window")
                        
                        if recording_url is None:
                            set_exotel_recording_url(call_id=conversation_id, call_sid=call_sid)
                        else:
                            # If recording URL is already available, update directly
                            update_call(conversation_id, record_url=recording_url)
                            logger.info(f"[Background] Updated call with existing recording URL: {recording_url}")
                    else:
                        logger.info("[Background] Recording is too old, skipping processing")
                        
                except ValueError as e:
                    logger.error(f"[Background] Error parsing date: {e}")
                except Exception as e:
                    logger.error(f"[Background] Error processing time: {e}")
            
            elif recording_url is None and status == "completed":
                # If no date_updated but status is completed, still try to get recording
                logger.info("[Background] No date_updated but status is completed, fetching recording")
                set_exotel_recording_url(call_id=conversation_id, call_sid=call_sid)
            
            elif recording_url is not None and status == "completed":
                # If we have recording URL directly, update immediately
                logger.info("[Background] Recording URL available, updating directly")
                update_call(conversation_id, record_url=recording_url)
                logger.info(f"[Background] Updated call with recording URL: {recording_url}")
                
        except Exception as e:
            logger.error(f"[Background] Error processing recording: {e}")

    async def recordings(self, request: Request, conversation_id: str):
        """
        Recordings endpoint - now processes in background to avoid blocking
        """
        logger.info(f"Recording endpoint hit for conversation: {conversation_id}")
        
        try:
            # Get request body
            body = await request.body()
            logger.info(f"Record event body: {body}")
            
            # Check if the body is form data
            content_type = request.headers.get('content-type', '').lower()
            
            if 'multipart/form-data' in content_type:
                # Handle multipart form data
                form = await request.form()
                parsed_body = {key: form.getlist(key) for key in form}
            else:
                # Handle URL-encoded data
                parsed_body = urllib.parse.parse_qs(body.decode('utf-8'))
            
            logger.info(f"Parsed body: {parsed_body}")
            
            # Extract data from parsed body - handle both list and direct values
            def safe_extract(data, key, default=None):
                value = data.get(key, [default])
                return value[0] if isinstance(value, list) and value else default
            
            call_sid = safe_extract(parsed_body, "CallSid")
            recording_url = safe_extract(parsed_body, "record_url")
            status = safe_extract(parsed_body, "Status")
            date_updated = safe_extract(parsed_body, "DateUpdated")
            
            logger.info(f"Extracted - CallSid: {call_sid}, Status: {status}, DateUpdated: {date_updated}, RecordingUrl: {recording_url}")
            
            # Process recording in background thread if we have required data
            if call_sid and status:
                try:
                    loop = asyncio.get_event_loop()
                    loop.run_in_executor(
                        self.executor,
                        self.process_recording_background,
                        conversation_id,
                        call_sid,
                        recording_url,
                        status,
                        date_updated
                    )
                    logger.info(f"[Background] Queued recording processing for call_sid: {call_sid}")
                except Exception as e:
                    logger.error(f"Error queuing background task: {e}")
            else:
                logger.warning(f"Missing required data - CallSid: {call_sid}, Status: {status}")
            
            # Return immediately to avoid blocking the caller
            return Response(status_code=200, content="OK")
            
        except Exception as e:
            logger.error(f"Error in recordings endpoint: {e}")
            return Response(status_code=500, content="Internal Server Error")

    def shutdown(self):
        """
        Cleanup method to shutdown the executor
        """
        logger.info("Shutting down recording processor...")
        try:
            self.executor.shutdown(wait=True, timeout=30)  # Add timeout
            logger.info("Recording processor shutdown complete")
        except Exception as e:
            logger.error(f"Error during executor shutdown: {e}")

    def create_inbound_route(
        self,
        inbound_call_config: AbstractInboundCallConfig,
    ):
        async def twilio_route(
            twilio_config: TwilioConfig,
            twilio_sid: str = Form(alias="CallSid"),
            twilio_from: str = Form(alias="From"),
            twilio_to: str = Form(alias="To"),
        ) -> Response:
            call_config = TwilioCallConfig(
                transcriber_config=inbound_call_config.transcriber_config
                or TwilioCallConfig.default_transcriber_config(),
                agent_config=inbound_call_config.agent_config,
                synthesizer_config=inbound_call_config.synthesizer_config
                or TwilioCallConfig.default_synthesizer_config(),
                twilio_config=twilio_config,
                twilio_sid=twilio_sid,
                from_phone=twilio_from,
                to_phone=twilio_to,
                direction="inbound",
            )

            conversation_id = create_conversation_id()
            await self.config_manager.save_config(conversation_id, call_config)
            return get_connection_twiml(base_url=self.base_url, call_id=conversation_id)

        async def vonage_route(vonage_config: VonageConfig, request: Request):
            vonage_answer_request = VonageAnswerRequest.parse_obj(await request.json())
            call_config = VonageCallConfig(
                transcriber_config=inbound_call_config.transcriber_config
                or VonageCallConfig.default_transcriber_config(),
                agent_config=inbound_call_config.agent_config,
                synthesizer_config=inbound_call_config.synthesizer_config
                or VonageCallConfig.default_synthesizer_config(),
                vonage_config=vonage_config,
                vonage_uuid=vonage_answer_request.uuid,
                to_phone=vonage_answer_request.from_,
                from_phone=vonage_answer_request.to,
                direction="inbound",
            )
            conversation_id = create_conversation_id()
            await self.config_manager.save_config(conversation_id, call_config)
            vonage_client = VonageClient(
                base_url=self.base_url,
                maybe_vonage_config=vonage_config,
                record_calls=vonage_config.record,
            )
            return vonage_client.create_call_ncco(
                conversation_id=conversation_id,
                record=vonage_config.record,
            )

        async def plivo_route(plivo_config: PlivoConfig, request: Request):
            call_config = PlivoCallConfig(
                transcriber_config=inbound_call_config.transcriber_config
                or PlivoCallConfig.default_transcriber_config(),
                agent_config=inbound_call_config.agent_config,
                synthesizer_config=inbound_call_config.synthesizer_config
                or PlivoCallConfig.default_synthesizer_config(),
                plivo_config=plivo_config,
                plivo_sid="",
                from_phone="",
                to_phone="",
                direction="inbound",
            )
            conversation_id = create_conversation_id()
            await self.config_manager.save_config(conversation_id, call_config)
            return get_connection_plivoxml(base_url=self.base_url, call_id=conversation_id)

        if isinstance(inbound_call_config, TwilioInboundCallConfig):
            logger.info(
                f"Set up inbound call TwiML at https://{self.base_url}{inbound_call_config.url}"
            )
            return partial(twilio_route, inbound_call_config.twilio_config)
        elif isinstance(inbound_call_config, VonageInboundCallConfig):
            logger.info(
                f"Set up inbound call NCCO at https://{self.base_url}{inbound_call_config.url}"
            )
            return partial(vonage_route, inbound_call_config.vonage_config)
        elif isinstance(inbound_call_config, PlivoInboundCallConfig):
            logger.info(
                f"Set up inbound call Plivo XML at https://{self.base_url}{inbound_call_config.url}"
            )
            return partial(plivo_route, inbound_call_config.plivo_config)
        else:
            raise ValueError(f"Unknown inbound call config type {type(inbound_call_config)}")

    async def end_outbound_call(self, conversation_id: str):
        # TODO validation via twilio_client
        call_config = await self.config_manager.get_config(conversation_id)
        if not call_config:
            raise ValueError(f"Could not find call config for {conversation_id}")
        telephony_client: AbstractTelephonyClient
        if isinstance(call_config, TwilioCallConfig):
            telephony_client = TwilioClient(
                base_url=self.base_url, maybe_twilio_config=call_config.twilio_config
            )
            await telephony_client.end_call(call_config.twilio_sid)
        elif isinstance(call_config, VonageCallConfig):
            telephony_client = VonageClient(
                base_url=self.base_url, maybe_vonage_config=call_config.vonage_config
            )
            await telephony_client.end_call(call_config.vonage_uuid)
        elif isinstance(call_config, PlivoCallConfig):
            telephony_client = PlivoClient(
                base_url=self.base_url, maybe_plivo_config=call_config.plivo_config
            )
            await telephony_client.end_call(call_config.plivo_sid)
        return {"id": conversation_id}

    def get_router(self) -> APIRouter:
        return self.router
